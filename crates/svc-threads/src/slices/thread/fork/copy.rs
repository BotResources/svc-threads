//! The copies a fork holds: every copied message, entry, block (children
//! included), citation, annotation and artifact takes the id
//! [`contract_threads::fork_copy_id`] derives from the fork's id and its own,
//! and whatever names one of them inside the copy names its copy. An id of
//! anything outside the copied objects is kept as it is.
//!
//! What names a copied object, and is rewritten:
//!
//! - a block's entry, parent block and, for a tool result, the call it answers
//!   (`entry_block.entry_id`, `parent_id`, `call_id`);
//! - a citation of a text block (`citations[].id` of its payload);
//! - an entry's own references to another entry or block: an agent mail's
//!   `in_reply_to`, a compaction's `covers_up_to`, an agent request's
//!   `origin.block` when the request came from a tool call;
//! - an annotation's entry (`after_entry_id`), and an `ARTIFACT` annotation's
//!   artifact.
//!
//! What is kept: a `THREAD_REFERENCE`'s thread and a `JOB_REFERENCE`'s Job, a
//! message's Job, the conversation, request and task ids of an entry, the
//! agents and humans, and every other payload byte for byte (a thinking's
//! replay material, a tool call's arguments, a structured content).
//!
//! Pure: what to copy is loaded by the caller, under the origin's lock.

use std::collections::{BTreeSet, HashSet};

use chrono::{DateTime, TimeDelta, Utc};

use contract_threads::fork_copy_id;
use contract_threads::llm::{
    BlockId, BlockRecord, ContentBlockKind, EntryId, EntryRecord, Error, OpaqueJson, TurnEntryKind,
    TurnId,
};
use contract_threads::{Annotation, AnnotationBody, ArtifactRef, PlacedAnnotation};
use serde_json::Value;
use service_engine::error::EngineError;
use uuid::Uuid;

use crate::fault::corrupt;
use crate::slices::artifact::state::{ArtifactState, ArtifactStatus};
use crate::slices::message::content::Content;
use crate::slices::message::state::MessageState;
use crate::slices::message::store::observed_at_of;

/// The ids of a fork's copies: an origin id among the copied ones takes its
/// derived copy id, any other id is kept.
#[derive(Debug, Clone)]
pub struct Remap {
    fork: Uuid,
    copied: HashSet<Uuid>,
}

impl Remap {
    /// `copied`: every id the copied messages hold (their own, their entries',
    /// blocks', citations' and annotations'), and their copied artifacts'.
    pub fn new(fork: Uuid, copied: impl IntoIterator<Item = Uuid>) -> Self {
        Self {
            fork,
            copied: copied.into_iter().collect(),
        }
    }

    /// The id, in the fork, of what `id` names.
    pub fn id(&self, id: Uuid) -> Uuid {
        if self.copied.contains(&id) {
            fork_copy_id(self.fork, id)
        } else {
            id
        }
    }

    /// Every copy id, sorted.
    pub fn copies(&self) -> Vec<Uuid> {
        self.copied
            .iter()
            .map(|id| fork_copy_id(self.fork, *id))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// The copy of an origin message in the fork: its author (a user author
    /// whether or not a member of the fork), Job, status, deleted mark, dates
    /// and turn kept, its content remapped, at version 1 — a new object, never
    /// changed yet.
    pub fn message(&self, origin: &MessageState) -> Result<MessageState, EngineError> {
        let id = self.id(origin.id);
        let turn = TurnId::from_uuid(id).map_err(corrupt)?;
        Ok(MessageState {
            id,
            thread_id: self.fork,
            author: origin.author.clone(),
            job_id: origin.job_id,
            status: origin.status,
            deleted: origin.deleted,
            created_at: origin.created_at,
            edited_at: origin.edited_at,
            version: 1,
            turn_kind: origin.turn_kind,
            observed_at: origin.observed_at.clone(),
            content: self.content(turn, &origin.content).map_err(corrupt)?,
            members: BTreeSet::new(),
            pending: Vec::new(),
        })
    }

    /// The copy of an origin message's `ATTACHED` artifact: the same name,
    /// media type, size, digest and bytes (its blob reference, shared),
    /// attached to the message's copy, at version 1.
    pub fn artifact(&self, origin: &ArtifactState) -> ArtifactState {
        ArtifactState {
            id: self.id(origin.id),
            thread_id: self.fork,
            message_id: origin.message_id.map(|message| self.id(message)),
            name: origin.name.clone(),
            media_type: origin.media_type.clone(),
            size: origin.size,
            sha256: origin.sha256.clone(),
            blob_ref: origin.blob_ref,
            blob_shared: true,
            status: ArtifactStatus::Attached,
            created_at: origin.created_at,
            version: 1,
            members: BTreeSet::new(),
            pending: Vec::new(),
        }
    }

    fn content(&self, turn: TurnId, content: &Content) -> Result<Content, Error> {
        Ok(Content {
            entries: content
                .entries
                .iter()
                .map(|entry| self.entry(turn, entry))
                .collect::<Result<_, _>>()?,
            blocks: content
                .blocks
                .iter()
                .map(|block| self.block(block))
                .collect::<Result<_, _>>()?,
            annotations: content
                .annotations
                .iter()
                .map(|placed| self.annotation(placed))
                .collect(),
        })
    }

    fn entry(&self, turn: TurnId, entry: &EntryRecord) -> Result<EntryRecord, Error> {
        let mut copy = EntryRecord::new(
            EntryId::from_uuid(self.id(entry.id().as_uuid()))?,
            turn,
            entry.kind(),
            entry.state(),
            self.entry_payload(entry.kind(), entry.payload())?,
        );
        if let Some(sender) = entry.sender() {
            copy = copy.with_sender(sender.clone());
        }
        if let Some(author) = entry.author() {
            copy = copy.with_author(author.clone());
        }
        if let Some(observed_at) = entry.observed_at() {
            copy = copy.with_observed_at(observed_at.clone());
        }
        Ok(copy)
    }

    fn block(&self, block: &BlockRecord) -> Result<BlockRecord, Error> {
        let block_id = |id: BlockId| BlockId::from_uuid(self.id(id.as_uuid()));
        let mut copy = BlockRecord::new(
            block_id(block.id())?,
            EntryId::from_uuid(self.id(block.entry().as_uuid()))?,
            block.kind(),
            block.state(),
            self.block_payload(block.kind(), block.payload())?,
        );
        if let Some(parent) = block.parent() {
            copy = copy.with_parent(block_id(parent)?);
        }
        if let Some(call) = block.call() {
            copy = copy.with_call(block_id(call)?);
        }
        if let Some(observed_at) = block.observed_at() {
            copy = copy.with_observed_at(observed_at.clone());
        }
        Ok(copy)
    }

    fn annotation(&self, placed: &PlacedAnnotation) -> PlacedAnnotation {
        let body = match &placed.annotation.body {
            AnnotationBody::Artifact(artifact) => AnnotationBody::Artifact(ArtifactRef {
                artifact_id: self.id(artifact.artifact_id),
            }),
            other => other.clone(),
        };
        PlacedAnnotation::new(
            self.id(placed.after_entry_id),
            Annotation::new(self.id(placed.annotation.id), body),
        )
    }

    /// An entry's payload, with the one reference its kind holds to another
    /// entry or block rewritten. A request that came from a request, not a
    /// tool call, has no `origin.block`.
    fn entry_payload(
        &self,
        kind: TurnEntryKind,
        payload: &OpaqueJson,
    ) -> Result<OpaqueJson, Error> {
        let pointer = match kind {
            TurnEntryKind::AgentMail => "/in_reply_to",
            TurnEntryKind::Compaction => "/covers_up_to",
            TurnEntryKind::AgentRequest => "/origin/block",
            _ => return Ok(payload.clone()),
        };
        let mut value = json_of(payload)?;
        let changed = value
            .pointer_mut(pointer)
            .is_some_and(|slot| self.rewrite(slot));
        if changed {
            opaque_of(value)
        } else {
            Ok(payload.clone())
        }
    }

    /// A text block's payload, its citations' ids rewritten; any other block's
    /// payload as it is.
    fn block_payload(
        &self,
        kind: ContentBlockKind,
        payload: &OpaqueJson,
    ) -> Result<OpaqueJson, Error> {
        if kind != ContentBlockKind::Text {
            return Ok(payload.clone());
        }
        let mut value = json_of(payload)?;
        let mut changed = false;
        if let Some(citations) = value.get_mut("citations").and_then(Value::as_array_mut) {
            for citation in citations {
                if let Some(slot) = citation.get_mut("id") {
                    changed |= self.rewrite(slot);
                }
            }
        }
        if changed {
            opaque_of(value)
        } else {
            Ok(payload.clone())
        }
    }

    /// Rewrites an id written as a string, when it names a copied object.
    fn rewrite(&self, slot: &mut Value) -> bool {
        let Some(id) = slot.as_str().and_then(|text| Uuid::parse_str(text).ok()) else {
            return false;
        };
        let copy = self.id(id);
        if copy == id {
            return false;
        }
        *slot = Value::String(copy.hyphenated().to_string());
        true
    }
}

/// Keeps a fork's list in its origin's order. A copy keeps its origin's
/// `created_at`, and a list is ordered by `created_at`, then id; a copy's id
/// keeps only the millisecond of its origin's, so two origin messages stored
/// under one `created_at` (possible for messages stored before 0.12, or
/// imported) could swap in the fork. A copy dated no later than the copy
/// before it, in `copies` or the last of an earlier batch (`previous`), is
/// dated one microsecond after it instead, and a user message's turn takes
/// that date as its observed time, as a stored user message's does. Returns
/// the date of the last copy.
pub fn keep_list_order(
    copies: &mut [MessageState],
    mut previous: Option<DateTime<Utc>>,
) -> Result<Option<DateTime<Utc>>, EngineError> {
    for copy in copies {
        if let Some(before) = previous
            && copy.created_at <= before
        {
            copy.created_at = before + TimeDelta::microseconds(1);
            if copy.author_user().is_some() {
                copy.observed_at = Some(observed_at_of(copy.created_at)?);
            }
        }
        previous = Some(copy.created_at);
    }
    Ok(previous)
}

fn json_of(payload: &OpaqueJson) -> Result<Value, Error> {
    payload.deserialize_into()
}

fn opaque_of(value: Value) -> Result<OpaqueJson, Error> {
    OpaqueJson::from_serialize(&value)
}

#[cfg(test)]
mod tests {
    use chrono::SubsecRound;
    use contract_threads::llm::{
        AITurn, AgentId, AgentMail, Author, BlockId, Citation, CitationId, CitationSource,
        ClosureReason, Compaction, ContentBlock, ConversationId, EntryId, HumanId, HumanMessage,
        InputTurn, ModelResponse, PlainBlock, RecordSet, ResponseEnding, ResponseMetadata,
        RuntimeToolCall, RuntimeToolResult, RuntimeToolResults, TextBlock, ToolName, Turn,
        TurnClosure, TurnEntry, TurnKind, TurnRecord,
    };
    use contract_threads::{JobRef, MessageStatus, ThreadRef};

    use super::*;
    use crate::slices::message::state::MessageAuthor;
    use crate::slices::message::state::tests::message_in;

    fn v7() -> Uuid {
        Uuid::now_v7()
    }

    fn text(id: Uuid, text: &str) -> TextBlock {
        TextBlock::new(BlockId::from_uuid(id).unwrap(), text).unwrap()
    }

    /// A conversation of three messages: a user's question; an agent's turn
    /// calling a tool, receiving its result and answering with a cited text,
    /// annotated; a mail to that agent replying to its answer, beside a
    /// compaction of its history up to that answer.
    struct Origin {
        thread: Uuid,
        agent: AgentId,
        question: MessageState,
        answer: MessageState,
        follow_up: MessageState,
        call: Uuid,
        result: Uuid,
        response: Uuid,
        cited: Uuid,
        citation: Uuid,
        annotation: Uuid,
        artifact: Uuid,
        outside_thread: Uuid,
        outside_job: Uuid,
        outside_entry: Uuid,
        source_conversation: Uuid,
    }

    fn origin() -> Origin {
        let thread = v7();
        let agent = AgentId::from_uuid(v7()).unwrap();
        let user = v7();

        let question_id = v7();
        let human = HumanMessage::new(
            EntryId::from_uuid(v7()).unwrap(),
            HumanId::from_uuid(user).unwrap(),
            vec![PlainBlock::try_from(ContentBlock::Text(text(v7(), "what is it?"))).unwrap()],
        )
        .unwrap();
        let question_turn: Turn =
            InputTurn::new(TurnId::from_uuid(question_id).unwrap(), vec![human.into()])
                .unwrap()
                .into();
        let mut question = message_in(&[user]);
        question.id = question_id;
        question.thread_id = thread;
        question.turn_kind = TurnKind::InputTurn;
        question.author = MessageAuthor::User {
            user_id: user,
            display_name: None,
            in_roster: true,
        };
        question.content = Content::of_turn(&question_turn, Vec::new()).unwrap();

        let answer_id = v7();
        let (call, result, response, cited, citation) = (v7(), v7(), v7(), v7(), v7());
        let tool = ToolName::new("search").unwrap();
        let call_block = RuntimeToolCall::new(
            BlockId::from_uuid(call).unwrap(),
            tool.clone(),
            OpaqueJson::from_serialize(&serde_json::json!({ "q": "it" })).unwrap(),
        )
        .unwrap();
        let mut ai = AITurn::open(
            TurnId::from_uuid(answer_id).unwrap(),
            agent,
            Author::new("Analyst").unwrap(),
        );
        let calling = EntryId::from_uuid(v7()).unwrap();
        ai.push_entry(
            ModelResponse::new(
                calling,
                vec![ContentBlock::from(call_block)],
                ResponseEnding::tool_use(),
                ResponseMetadata::new(),
            )
            .unwrap()
            .into(),
        )
        .unwrap();
        ai.push_entry(
            RuntimeToolResults::new(
                EntryId::from_uuid(v7()).unwrap(),
                vec![
                    RuntimeToolResult::new(
                        BlockId::from_uuid(result).unwrap(),
                        BlockId::from_uuid(call).unwrap(),
                        tool,
                        false,
                        vec![
                            PlainBlock::try_from(ContentBlock::Text(text(v7(), "found"))).unwrap(),
                        ],
                    )
                    .unwrap(),
                ],
            )
            .unwrap()
            .into(),
        )
        .unwrap();
        let cited_text = text(cited, "it is this")
            .with_citations(vec![Citation::new(
                CitationId::from_uuid(citation).unwrap(),
                CitationSource::new("kb:1").unwrap(),
            )])
            .unwrap();
        ai.push_entry(
            ModelResponse::new(
                EntryId::from_uuid(response).unwrap(),
                vec![cited_text.into()],
                ResponseEnding::finished(),
                ResponseMetadata::new(),
            )
            .unwrap()
            .into(),
        )
        .unwrap();
        ai.push_entry(
            TurnClosure::new(
                EntryId::from_uuid(v7()).unwrap(),
                ClosureReason::completed(),
            )
            .into(),
        )
        .unwrap();
        let (annotation, artifact, outside_thread, outside_job) = (v7(), v7(), v7(), v7());
        let annotations = vec![
            PlacedAnnotation::new(
                response,
                Annotation::new(
                    annotation,
                    AnnotationBody::Artifact(ArtifactRef {
                        artifact_id: artifact,
                    }),
                ),
            ),
            PlacedAnnotation::new(
                response,
                Annotation::new(
                    v7(),
                    AnnotationBody::ThreadReference(ThreadRef {
                        thread_id: outside_thread,
                    }),
                ),
            ),
            PlacedAnnotation::new(
                calling.as_uuid(),
                Annotation::new(
                    v7(),
                    AnnotationBody::JobReference(JobRef {
                        job_id: outside_job,
                    }),
                ),
            ),
        ];
        let mut answer = message_in(&[user]);
        answer.id = answer_id;
        answer.thread_id = thread;
        answer.job_id = Some(outside_job);
        answer.author = MessageAuthor::Agent {
            agent,
            name: Author::new("Analyst").unwrap(),
        };
        answer.content = Content::of_turn(&Turn::AITurn(ai), annotations).unwrap();

        let follow_up_id = v7();
        let (source_conversation, outside_entry) = (v7(), v7());
        let mail = AgentMail::new(
            EntryId::from_uuid(v7()).unwrap(),
            AgentId::from_uuid(v7()).unwrap(),
            Author::new("Critic").unwrap(),
            ConversationId::from_uuid(source_conversation).unwrap(),
            vec![PlainBlock::try_from(ContentBlock::Text(text(v7(), "a note"))).unwrap()],
        )
        .unwrap()
        .with_in_reply_to(EntryId::from_uuid(response).unwrap());
        let unanswered = AgentMail::new(
            EntryId::from_uuid(v7()).unwrap(),
            AgentId::from_uuid(v7()).unwrap(),
            Author::new("Critic").unwrap(),
            ConversationId::from_uuid(source_conversation).unwrap(),
            vec![PlainBlock::try_from(ContentBlock::Text(text(v7(), "elsewhere"))).unwrap()],
        )
        .unwrap()
        .with_in_reply_to(EntryId::from_uuid(outside_entry).unwrap());
        let compaction = Compaction::new(
            EntryId::from_uuid(v7()).unwrap(),
            agent,
            "a summary",
            EntryId::from_uuid(response).unwrap(),
        )
        .unwrap();
        let follow_up_turn: Turn = InputTurn::new(
            TurnId::from_uuid(follow_up_id).unwrap(),
            vec![
                TurnEntry::from(mail).try_into().unwrap(),
                TurnEntry::from(unanswered).try_into().unwrap(),
                TurnEntry::from(compaction).try_into().unwrap(),
            ],
        )
        .unwrap()
        .into();
        let mut follow_up = message_in(&[user]);
        follow_up.id = follow_up_id;
        follow_up.thread_id = thread;
        follow_up.turn_kind = TurnKind::InputTurn;
        follow_up.content = Content::of_turn(&follow_up_turn, Vec::new()).unwrap();

        Origin {
            thread,
            agent,
            question,
            answer,
            follow_up,
            call,
            result,
            response,
            cited,
            citation,
            annotation,
            artifact,
            outside_thread,
            outside_job,
            outside_entry,
            source_conversation,
        }
    }

    impl Origin {
        fn messages(&self) -> [&MessageState; 3] {
            [&self.question, &self.answer, &self.follow_up]
        }

        /// What the store's `message_identity` holds for the copied messages,
        /// with the copied artifact.
        fn remap(&self, fork: Uuid) -> Remap {
            let mut held: Vec<Uuid> = vec![self.artifact];
            for message in self.messages() {
                held.push(message.id);
                held.extend(message.content.identities());
            }
            Remap::new(fork, held)
        }
    }

    fn record_of(message: &MessageState) -> TurnRecord {
        message.turn_record().unwrap()
    }

    /// The fork's records loaded as the runner's context loads them: one set,
    /// the thread id as the conversation's.
    fn conversation_of(thread: Uuid, messages: &[MessageState]) -> RecordSet {
        let mut entries = Vec::new();
        let mut blocks = Vec::new();
        for message in messages {
            let (complete_entries, complete_blocks) = message.content.complete_rows();
            entries.extend(complete_entries);
            blocks.extend(complete_blocks);
        }
        let set = RecordSet::new()
            .with_turns(messages.iter().map(record_of).collect())
            .with_entries(entries)
            .with_blocks(blocks);
        set.to_conversation(ConversationId::from_uuid(thread).unwrap())
            .unwrap_or_else(|error| panic!("the conversation does not load: {error}"));
        set
    }

    #[test]
    fn every_copied_object_takes_its_derived_id_and_the_references_inside_follow() {
        let origin = origin();
        let fork = v7();
        let remap = origin.remap(fork);
        let copy = remap.message(&origin.answer).unwrap();
        let derived = |id: Uuid| fork_copy_id(fork, id);

        assert_eq!(copy.id, derived(origin.answer.id));
        assert_eq!(copy.thread_id, fork);
        for (entry, original) in copy
            .content
            .entries
            .iter()
            .zip(&origin.answer.content.entries)
        {
            assert_eq!(entry.id().as_uuid(), derived(original.id().as_uuid()));
            assert_eq!(entry.turn().as_uuid(), copy.id);
            assert_eq!(entry.kind(), original.kind());
        }
        for (block, original) in copy
            .content
            .blocks
            .iter()
            .zip(&origin.answer.content.blocks)
        {
            assert_eq!(block.id().as_uuid(), derived(original.id().as_uuid()));
            assert_eq!(block.entry().as_uuid(), derived(original.entry().as_uuid()));
            assert_eq!(
                block.parent().map(|parent| parent.as_uuid()),
                original.parent().map(|parent| derived(parent.as_uuid()))
            );
        }
        let result = copy
            .content
            .blocks
            .iter()
            .find(|block| block.id().as_uuid() == derived(origin.result))
            .expect("the tool result is copied");
        assert_eq!(
            result.call().map(|call| call.as_uuid()),
            Some(derived(origin.call)),
            "a tool result answers its call's copy"
        );
        let cited = copy
            .content
            .blocks
            .iter()
            .find(|block| block.id().as_uuid() == derived(origin.cited))
            .expect("the cited text is copied");
        assert_eq!(
            crate::slices::message::content::citation_ids(cited),
            [derived(origin.citation)]
        );

        let annotations = &copy.content.annotations;
        assert_eq!(annotations[0].annotation.id, derived(origin.annotation));
        assert_eq!(annotations[0].after_entry_id, derived(origin.response));
        assert_eq!(
            annotations[0].annotation.body.artifact(),
            Some(derived(origin.artifact))
        );
        assert_eq!(
            annotations[1].annotation.body,
            AnnotationBody::ThreadReference(ThreadRef {
                thread_id: origin.outside_thread
            }),
            "a referenced thread is kept"
        );
        assert_eq!(
            annotations[2].annotation.body,
            AnnotationBody::JobReference(JobRef {
                job_id: origin.outside_job
            }),
            "a referenced Job is kept"
        );
        assert_eq!(copy.job_id, Some(origin.outside_job));

        let mut ids = vec![copy.id];
        ids.extend(copy.content.identities());
        assert_eq!(
            crate::slices::message::content::first_repeated(ids.iter().copied()),
            None
        );
        let originals: HashSet<Uuid> = origin
            .answer
            .content
            .identities()
            .into_iter()
            .chain([origin.answer.id])
            .collect();
        assert!(
            ids.iter().all(|id| !originals.contains(id)),
            "no copy holds an origin id"
        );
    }

    #[test]
    fn an_entrys_references_follow_their_copies_and_an_outside_entry_is_kept() {
        let origin = origin();
        let fork = v7();
        let copy = origin.remap(fork).message(&origin.follow_up).unwrap();
        let payloads: Vec<serde_json::Value> = copy
            .content
            .entries
            .iter()
            .map(|entry| serde_json::to_value(entry.payload()).unwrap())
            .collect();
        assert_eq!(
            payloads[0]["in_reply_to"],
            serde_json::json!(fork_copy_id(fork, origin.response))
        );
        assert_eq!(
            payloads[1]["in_reply_to"],
            serde_json::json!(origin.outside_entry),
            "an entry outside the copy is kept"
        );
        assert_eq!(
            payloads[0]["source_conversation"],
            serde_json::json!(origin.source_conversation),
            "another conversation is kept"
        );
        assert_eq!(
            payloads[2]["covers_up_to"],
            serde_json::json!(fork_copy_id(fork, origin.response))
        );
    }

    /// The runner's context rebuilds a fork's conversation with the library,
    /// the fork's id as the conversation's: a turn with a tool call and its
    /// result, an agent mail and a compaction covering a copied answer load,
    /// whole and as the agent's projected thread.
    #[test]
    fn the_forks_conversation_loads_through_the_library() {
        let origin = origin();
        conversation_of(
            origin.thread,
            &[
                origin.question.clone(),
                origin.answer.clone(),
                origin.follow_up.clone(),
            ],
        );

        let fork = v7();
        let remap = origin.remap(fork);
        let copies: Vec<MessageState> = origin
            .messages()
            .iter()
            .map(|message| remap.message(message).unwrap())
            .collect();
        let set = conversation_of(fork, &copies);
        set.into_projected_thread(ConversationId::from_uuid(fork).unwrap(), origin.agent)
            .unwrap_or_else(|error| panic!("the agent context does not load: {error}"));
    }

    /// The control: the same copy with its compaction still covering the
    /// origin's answer does not load — the rewrite is what makes it whole.
    #[test]
    fn a_copy_whose_compaction_still_covers_the_origins_entry_does_not_load() {
        let origin = origin();
        let fork = v7();
        let remap = origin.remap(fork);
        let mut copies: Vec<MessageState> = origin
            .messages()
            .iter()
            .map(|message| remap.message(message).unwrap())
            .collect();
        let follow_up = &mut copies[2];
        let compaction = follow_up.content.entries[2].clone();
        assert_eq!(compaction.kind(), TurnEntryKind::Compaction);
        let mut payload = serde_json::to_value(compaction.payload()).unwrap();
        payload["covers_up_to"] = serde_json::json!(origin.response);
        follow_up.content.entries[2] = EntryRecord::new(
            compaction.id(),
            compaction.turn(),
            compaction.kind(),
            compaction.state(),
            serde_json::from_value(payload).unwrap(),
        );
        let messages: Vec<MessageState> = copies;
        let mut entries = Vec::new();
        let mut blocks = Vec::new();
        for message in &messages {
            let (complete_entries, complete_blocks) = message.content.complete_rows();
            entries.extend(complete_entries);
            blocks.extend(complete_blocks);
        }
        let set = RecordSet::new()
            .with_turns(messages.iter().map(record_of).collect())
            .with_entries(entries)
            .with_blocks(blocks);
        assert!(
            set.to_conversation(ConversationId::from_uuid(fork).unwrap())
                .is_err()
        );
    }

    #[test]
    fn a_fork_cut_before_a_reference_keeps_it_and_still_loads_when_the_reference_is_outside() {
        let origin = origin();
        let fork = v7();
        let mut held: Vec<Uuid> = vec![origin.question.id];
        held.extend(origin.question.content.identities());
        let copy = Remap::new(fork, held).message(&origin.question).unwrap();
        conversation_of(fork, &[copy]);
    }

    #[test]
    fn a_copied_message_keeps_its_author_job_status_marks_and_dates_at_version_one() {
        let origin = origin();
        let fork = v7();
        let mut deleted = origin.question.clone();
        deleted.deleted = true;
        deleted.content = Content::default();
        deleted.version = 3;
        deleted.edited_at = Some(chrono::Utc::now());
        deleted.observed_at =
            Some(crate::slices::message::store::observed_at_of(deleted.created_at).unwrap());
        let copy = origin.remap(fork).message(&deleted).unwrap();
        assert_eq!(copy.author, deleted.author, "a user author, member or not");
        assert_eq!(copy.status, MessageStatus::Completed);
        assert!(copy.deleted);
        assert!(copy.content.is_empty());
        assert_eq!(copy.created_at, deleted.created_at);
        assert_eq!(copy.edited_at, deleted.edited_at);
        assert_eq!(copy.observed_at, deleted.observed_at);
        assert_eq!(copy.turn_kind, deleted.turn_kind);
        assert_eq!(copy.version, 1);
    }

    #[test]
    fn an_artifact_copy_shares_its_bytes_and_is_attached_to_the_messages_copy() {
        let origin = origin();
        let fork = v7();
        let original = ArtifactState {
            id: origin.artifact,
            thread_id: origin.thread,
            message_id: Some(origin.answer.id),
            name: "report.csv".into(),
            media_type: "text/csv".into(),
            size: 3,
            sha256: "a".repeat(64),
            blob_ref: v7(),
            blob_shared: false,
            status: ArtifactStatus::Attached,
            created_at: chrono::Utc::now(),
            version: 2,
            members: BTreeSet::new(),
            pending: Vec::new(),
        };
        let copy = origin.remap(fork).artifact(&original);
        assert_eq!(copy.id, fork_copy_id(fork, original.id));
        assert_eq!(copy.thread_id, fork);
        assert_eq!(copy.message_id, Some(fork_copy_id(fork, origin.answer.id)));
        assert_eq!(
            (&copy.name, &copy.media_type, copy.size, &copy.sha256),
            (
                &original.name,
                &original.media_type,
                original.size,
                &original.sha256
            )
        );
        assert_eq!(copy.blob_ref, original.blob_ref);
        assert!(copy.blob_shared);
        assert_eq!(copy.status, ArtifactStatus::Attached);
        assert!(copy.pending.is_empty(), "a copy records no fact of its own");
    }

    #[test]
    fn the_copy_ids_are_every_held_id_derived() {
        let fork = v7();
        let (a, b) = (v7(), v7());
        let remap = Remap::new(fork, [a, b, a]);
        let mut expected = vec![fork_copy_id(fork, a), fork_copy_id(fork, b)];
        expected.sort();
        assert_eq!(remap.copies(), expected);
        let outside = v7();
        assert_eq!(remap.id(outside), outside);
    }

    fn content_of(blocks: Vec<BlockRecord>) -> Content {
        Content {
            entries: Vec::new(),
            blocks,
            annotations: Vec::new(),
        }
    }

    fn turn_of(id: Uuid) -> TurnId {
        TurnId::from_uuid(id).unwrap()
    }

    #[test]
    fn a_request_from_a_tool_call_names_the_calls_copy_and_one_from_a_request_keeps_it() {
        use contract_threads::llm::{AgentRequest, RequestId, RequestOrigin};

        let origin = origin();
        let fork = v7();
        let request_id = v7();
        let entry = |origin: RequestOrigin| {
            AgentRequest::new(
                EntryId::from_uuid(v7()).unwrap(),
                AgentId::from_uuid(v7()).unwrap(),
                Author::new("Lead").unwrap(),
                ConversationId::from_uuid(v7()).unwrap(),
                origin,
                vec![PlainBlock::try_from(ContentBlock::Text(text(v7(), "look"))).unwrap()],
            )
            .unwrap()
        };
        let turn: Turn = InputTurn::new(
            TurnId::from_uuid(v7()).unwrap(),
            vec![
                TurnEntry::from(entry(RequestOrigin::tool_call(
                    BlockId::from_uuid(origin.call).unwrap(),
                )))
                .try_into()
                .unwrap(),
                TurnEntry::from(entry(RequestOrigin::request(
                    RequestId::from_uuid(request_id).unwrap(),
                )))
                .try_into()
                .unwrap(),
            ],
        )
        .unwrap()
        .into();
        let content = Content::of_turn(&turn, Vec::new()).unwrap();
        let copy = origin
            .remap(fork)
            .content(turn_of(fork_copy_id(fork, v7())), &content)
            .unwrap();
        let payloads: Vec<serde_json::Value> = copy
            .entries
            .iter()
            .map(|entry| serde_json::to_value(entry.payload()).unwrap())
            .collect();
        assert_eq!(
            payloads[0]["origin"],
            serde_json::json!({ "type": "tool_call", "block": fork_copy_id(fork, origin.call) })
        );
        assert_eq!(
            payloads[1]["origin"],
            serde_json::json!({ "type": "request", "id": request_id }),
            "a request id is outside the copy"
        );
    }

    #[test]
    fn a_provider_tool_result_answers_its_calls_copy() {
        let fork = v7();
        let (entry, call, result) = (v7(), v7(), v7());
        let record = |id: Uuid, kind| {
            BlockRecord::new(
                BlockId::from_uuid(id).unwrap(),
                EntryId::from_uuid(entry).unwrap(),
                kind,
                contract_threads::llm::RepresentationState::Complete,
                OpaqueJson::from_serialize(&serde_json::json!({})).unwrap(),
            )
        };
        let content = content_of(vec![
            record(call, ContentBlockKind::ProviderToolCall),
            record(result, ContentBlockKind::ProviderToolResult)
                .with_call(BlockId::from_uuid(call).unwrap()),
        ]);
        let copy = Remap::new(fork, [entry, call, result])
            .content(turn_of(fork_copy_id(fork, v7())), &content)
            .unwrap();
        assert_eq!(
            copy.blocks[1].call().map(|call| call.as_uuid()),
            Some(fork_copy_id(fork, call))
        );
        assert_eq!(copy.blocks[1].id().as_uuid(), fork_copy_id(fork, result));
    }

    #[test]
    fn the_citations_of_an_interrupted_text_block_follow_their_copies() {
        let fork = v7();
        let (entry, block, citation) = (v7(), v7(), v7());
        let content = content_of(vec![BlockRecord::new(
            BlockId::from_uuid(block).unwrap(),
            EntryId::from_uuid(entry).unwrap(),
            ContentBlockKind::Text,
            contract_threads::llm::RepresentationState::Interrupted,
            OpaqueJson::from_serialize(&serde_json::json!({
                "text": "it is th",
                "citations": [{ "id": citation, "source": "kb:1" }],
            }))
            .unwrap(),
        )]);
        let copy = Remap::new(fork, [entry, block, citation])
            .content(turn_of(fork_copy_id(fork, v7())), &content)
            .unwrap();
        assert_eq!(
            copy.blocks[0].state(),
            contract_threads::llm::RepresentationState::Interrupted
        );
        assert_eq!(
            crate::slices::message::content::citation_ids(&copy.blocks[0]),
            [fork_copy_id(fork, citation)]
        );
        assert_eq!(
            serde_json::to_value(copy.blocks[0].payload()).unwrap()["text"],
            "it is th"
        );
    }

    /// A message still `STREAMING` is not copied, so nothing it holds is among
    /// the copied ids: a later message's reference into it is kept.
    #[test]
    fn a_reference_into_a_skipped_streaming_message_is_kept() {
        let origin = origin();
        let fork = v7();
        let streaming_entry = v7();
        let mail = AgentMail::new(
            EntryId::from_uuid(v7()).unwrap(),
            AgentId::from_uuid(v7()).unwrap(),
            Author::new("Critic").unwrap(),
            ConversationId::from_uuid(v7()).unwrap(),
            vec![PlainBlock::try_from(ContentBlock::Text(text(v7(), "about that"))).unwrap()],
        )
        .unwrap()
        .with_in_reply_to(EntryId::from_uuid(streaming_entry).unwrap());
        let later: Turn = InputTurn::new(
            TurnId::from_uuid(v7()).unwrap(),
            vec![TurnEntry::from(mail).try_into().unwrap()],
        )
        .unwrap()
        .into();
        let content = Content::of_turn(&later, Vec::new()).unwrap();
        let mut held: Vec<Uuid> = content.identities();
        held.push(origin.question.id);
        let copy = Remap::new(fork, held)
            .content(turn_of(fork_copy_id(fork, v7())), &content)
            .unwrap();
        assert_eq!(
            serde_json::to_value(copy.entries[0].payload()).unwrap()["in_reply_to"],
            serde_json::json!(streaming_entry)
        );
    }

    #[test]
    fn copies_stored_under_one_date_keep_their_origins_order() {
        use chrono::{TimeDelta, Utc};

        use crate::slices::message::store::observed_at_of;

        let origin = origin();
        let at = Utc::now().trunc_subsecs(6);
        let user_copy = |at| {
            let mut copy = origin.question.clone();
            copy.created_at = at;
            copy.observed_at = Some(observed_at_of(at).unwrap());
            copy
        };
        let mut ai = origin.answer.clone();
        ai.created_at = at;
        ai.observed_at = None;
        let later = at + TimeDelta::milliseconds(5);
        let mut copies = vec![user_copy(at), user_copy(at), ai, user_copy(later)];
        let last = keep_list_order(&mut copies, None).unwrap();
        let micro = TimeDelta::microseconds(1);
        let dates: Vec<_> = copies.iter().map(|copy| copy.created_at).collect();
        assert_eq!(dates, [at, at + micro, at + micro * 2, later]);
        assert_eq!(
            copies[1].observed_at,
            Some(observed_at_of(at + micro).unwrap()),
            "a user message's turn is observed when it is dated"
        );
        assert_eq!(copies[2].observed_at, None, "an AI turn keeps its own");
        assert_eq!(
            copies[3].observed_at,
            Some(observed_at_of(later).unwrap()),
            "a copy dated after the one before keeps everything"
        );
        assert_eq!(last, Some(later));

        let mut next_batch = vec![user_copy(later)];
        keep_list_order(&mut next_batch, last).unwrap();
        assert_eq!(
            next_batch[0].created_at,
            later + micro,
            "the order holds across batches"
        );
    }
}
