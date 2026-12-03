# Changelog

All notable changes to `contract-threads`, the published language of
`svc-threads`, are documented in this file. The crate is released by its tag
`contract-threads/v{version}` alone; consumers depend on it by git tag.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Release headings are plain `## x.y.z`: CD tags a version only once its heading
exists.

## 0.11.0 - 2026-12-03

The published language of Threads 0.14 (registry patch 0.14.0): a thread is
forked from one of its messages.

### Added

- `ForkThread` (`integration.cmd.threads.thread.fork.v1`): a new thread holding
  a copy of an origin thread up to a named message, that message included or
  not, with its own owner and members. Answered by `thread.confirmed` or
  `thread.refused`.
- `ThreadForked` (`integration.evt.threads.thread.forked.v1`): one per confirmed
  fork, naming the fork, its origin, its owner and the origin's messages that
  were copied, in order.
- `fork_copy_id(fork_thread_id, origin_id)`: the id of a copy, derived, so that
  a consumer computes it without asking Threads. `FORK_MAX_MESSAGES` (10,000).
- `ReasonCode::ForkTooLarge` (`FORK_TOO_LARGE`). The enum is closed: a consumer
  of `thread.refused` built on an earlier version cannot decode it.

## 0.10.1 - 2026-12-02

The published language of Threads 0.13.1 (registry patch 0.13.1). A re-pin on
`br-llm-messages` 2.2.0, which adds the compaction entry and block of its
conversation; no change of the public surface.

### Changed

- `br-llm-messages` 2.1.0 → 2.2.0.

## 0.10.0 - 2026-11-23

The published language of Threads 0.12 (registry patch 0.12.0): a thread's
messages form one list, in the order they were stored. A message names no
other message.

### Added

- `StoreMessageV3` (`integration.cmd.threads.message.store.v3`,
  `command_type` `message.store`): `{ message_id, thread_id, job_id?,
  acting_user_id?, impersonator_id?, message: MessageTurn }`, the v2 form
  without `parent_message_id`. A `parent_message_id` a sender still writes is
  not read.
- `EraseMessages` (`integration.cmd.threads.message.erase.v1`,
  `command_type` `message.erase`): `{ thread_id, message_id, including,
  acting_user_id? }`. It erases every message stored after `message_id`, and
  `message_id` itself when `including` is set. It is answered by
  `message.confirmed` / `message.refused` like every message command.
  The ids an erased message held stay reserved in its thread (`KEY_REUSED`).
  A `message.store` sent before an erase is confirmed may be stored first, and
  then be erased too.
- `ReasonCode::CommandVersionRetired` (`COMMAND_VERSION_RETIRED`): the answer
  to `message.store` v1 and v2.
- `RETIRED_STORE_VERSIONS` (`[1, 2]`): the `message.store` versions Threads
  answers `COMMAND_VERSION_RETIRED`.

### Removed

- `StoreMessageV2` and `parent_message_id`: `message.store` v2 is retired.
  A consumer still on it keeps sending it from an earlier tag of this crate
  and receives `COMMAND_VERSION_RETIRED`.
- `v1::StoreMessage` and its message forms (`v1::NewMessage`,
  `v1::UserMessage`, `v1::AiMessage`, `v1::AiAuthor`, `v1::AiDelivery`):
  `message.store` v1 is retired. The 0.4 content forms (`v1::Block`,
  `v1::BlockBody`, `v1::Item`, `v1::StepItem`, `v1::ToolResultsItem`,
  `v1::Citation`, `v1::BlockKind`) stay. The `blocks` of a `message.edit` in
  the 0.4 form and the upgrade of what Threads 0.4 stored still read them.
- `MessageInvalidError::ParentNotInThread` (`parent_not_in_thread`) and
  `MessageInvalidError::StreamingV1` (`streaming_v1`): no message names a
  parent, and no v1 store is judged.

### Unchanged

- Every other command, the four answer events, the chunk format, and the
  members, summary and resources KV values with their manifests.

## 0.9.0 - 2026-11-18

The published language of Threads 0.11: the resources of each thread, a new
KV offer beside the members and summary entries.

### Added

- The `resources` module: `PublishedThreadResources { resources }`, the value
  of `threads.resources.{thread_id}` in the `PUBLISHED_LANGUAGE` bucket — every
  key of the thread with its ids, keys sorted, an empty object for a thread
  without resources; `RESOURCES_PREFIX` (`threads.resources.`),
  `RESOURCES_MANIFEST_KEY` (`threads.resources_manifest`), `RESOURCES_VERSION`
  (1), `resources_key`, `thread_id_from_resources_key` and
  `PublishedThreadResources::ids_of(key)`. Re-exported at the crate root:
  `PublishedThreadResources`, `RESOURCES_MANIFEST_KEY`, `RESOURCES_PREFIX`,
  `RESOURCES_VERSION`.

## 0.8.0 - 2026-11-05

The published language of Threads 0.8: the summary of each thread, a new KV
offer beside the members entry.

### Added

- The `summary` module: `PublishedThreadSummary { thread_id, title,
  parent_thread_id, origin_block_id, status, resolved_at, created_at,
  last_activity_at }`, the value of `threads.thread_summary.{thread_id}` in
  the `PUBLISHED_LANGUAGE` bucket; `SUMMARY_PREFIX`
  (`threads.thread_summary.`), `SUMMARY_MANIFEST_KEY`
  (`threads.thread_summary_manifest`), `SUMMARY_VERSION` (1), `summary_key`
  and `thread_id_from_summary_key`. `title`, `parent_thread_id`,
  `origin_block_id` and `resolved_at` are left out of the JSON when absent;
  `status` is the `ThreadStatus` literal; dates are RFC 3339. Re-exported at
  the crate root: `PublishedThreadSummary`, `SUMMARY_MANIFEST_KEY`,
  `SUMMARY_PREFIX`, `SUMMARY_VERSION`.
- A dependency on `chrono` (the workspace's, with `serde`), for the dates of
  the summary.

### Unchanged

- `PublishedThreadMembers`, its key and its manifest version: a sealed offer
  never changes. Every command and event keeps its wire.

## 0.7.0 - 2026-11-03

The published language of Threads 0.7 (registry patch 0.7.0): Threads no
longer runs a title Job.

### Removed

- **Breaking:** the `title_job` module — `TitleJobConfig` (its re-export at the
  crate root included) and the constants `CONTEXT_ROOT` (`threadsContext`),
  `TITLE_ROOT` (`threadsSetTitle`) and `FAILURE_ROOT` (`threadsFailTitleJob`).
  Threads creates no Job, so no Job configuration names its runner
  operations; `threadsContext` is still served, under the same name, and so is
  `threadsSetTitle`, now `threadsSetTitle(threadId, title)` without a Job (see
  the `svc-threads` 0.7.0 changelog). A consumer that read these names must
  drop them (a minor bump on the 0.x line).

### Changed

- The documentation of `SetTitle` and `DeleteThread` no longer mentions the
  title Job. Their wire is unchanged.

## 0.6.0 - 2026-10-29

The published language of Threads 0.6 (registry patch 0.6.0): a writer keeps a
waiting stream alive, and names the closure of the stream it completes or
fails.

### Added

- `Chunk::Keepalive` (wire `{"kind":"KEEPALIVE"}`) and `Chunk::keepalive()`: a
  chunk that carries no content. It takes its place in the order of the chunks
  and in `seal_hash` like any chunk.
- `CompleteMessageV2` (`message.complete`, version 2) and `FailMessageV2`
  (`message.fail`, version 2): `complete` and `fail` with an optional
  `closure`, the library's closure reason as `LibraryJson`. `FailMessageV2`
  keeps the optional `seal` of `FailMessage`. Without a `closure` they act as
  the version 1 commands.
- `LibraryJson::to_closure_reason()`: the library's `ClosureReason` read from
  that JSON, with the library's error when it cannot be read.

### Changed

- `Chunk` gains a variant: an exhaustive `match` over it no longer compiles
  (a minor bump on the 0.x line).
- Comments removed from the files this release touches.

## 0.5.0 - 2026-10-27

The published language of Threads 0.5 (registry patch 0.5.0): a message is a
turn of the `br-llm-messages` 2.1 model (schema `br-llm-messages/5`).

### Added

- `llm` re-exports **br-llm-messages 2.1.0** (was 0.5.0): commanders build
  turns, entries, blocks and response deltas with the exact library version
  Threads judges them by. 2.1 is additive over 2.0, but a 2.0 reader refuses
  what only 2.1 accepts (a `runtime_notice` entry, an order of entries 2.0
  refused, results after a closure for a call it left outstanding, a tool name
  over 64 characters): a commander writes those once the Threads it talks to
  reads 2.1. The refusal vocabulary is unchanged: 2.1 adds no error code.
- `LibraryJson`: the library's JSON carried as is and judged by Threads
  (`to_turn`, `to_entry`, `to_plain_block`, `to_delta`): a command or a chunk
  whose library part the library refuses still decodes, and is answered.
- `StoreMessageV2` (`integration.cmd.threads.message.store.v2`, `command_type`
  `message.store`, schema version 2): `message` is a `MessageTurn` —
  `USER` (`UserTurn { entry, annotations }`: the library's human message, its
  human the author; `annotations` exists to be refused
  `annotation_in_user_message`) or `AI` (`AiTurn { agent_id, author_name,
  delivery }`, `AiDelivery::Completed { turn, annotations }` — the library's
  `/5` turn, an AI turn of the agent or an input turn of incoming entries — or
  `AiDelivery::Streaming`).
- `Annotation { id, kind, content }` (`AnnotationBody`: `ARTIFACT`,
  `THREAD_REFERENCE`, `JOB_REFERENCE`, `ERROR`, `WARNING`, their 0.4 content
  shapes), `AnnotationKind`, `PlacedAnnotation { after_entry_id, annotation }`.
- `ThreadsCommand::VERSION` (default 1): the subject's `v{N}` and the
  envelope's schema version; `coords::versioned_command_coords`.
- `TURN_CONTENT_ACCUMULATOR` (`turn_content`).
- `v1`: the 0.4 forms of a message — `v1::StoreMessage` (`message.store` v1,
  deprecated, converted by Threads), `v1::Block`, `v1::BlockBody`, `v1::Item`,
  `v1::StepItem`, `v1::BlockKind`, … — the 0.4 library's content as raw JSON.

### Changed

- **Breaking:** `Chunk` is `DELTA { delta }` (a library `ResponseDelta`),
  `ENTRY { entry }` (a whole entry other than a model response) or
  `ANNOTATION { after_entry_id, annotation }`; `ChunkFrame::new` names the
  accumulator `turn_content`. `seal_hash` hashes as before.
- **Breaking:** `EditMessage` carries `content`, the human message's new plain
  blocks (the library's JSON), instead of `blocks`. (Threads still accepts the
  0.4 `blocks` on the same offer.)
- **Breaking:** `MessageInvalidError` is the 2.0 vocabulary: the 19 codes of
  the library's `ErrorCode` under their own names (`MessageInvalidError::
  of_library`), `library_refusal`, and Threads' own codes (`turn_id_mismatch`,
  `not_a_user_turn`, `annotation_in_user_message`, `annotation_entry_unknown`,
  `author_mismatch`, `human_message_in_ai_message`, `nul_character`,
  `parent_not_in_thread`, `chunk_unreadable`, `response_in_entry_chunk`,
  `response_still_producing`, `closure_by_writer`, `streaming_v1`,
  `v1_not_convertible`).
- `StoreMessageV2`: a whole AI turn closed by its writer is stored as the
  library accepts it, its closure giving the message's status (`completed`,
  `budget_exhausted` → `COMPLETED`; `cancelled` → `CANCELLED`; `failed`,
  `interrupted` → `FAILED`). An id of an entry, a block or a citation that is
  not a UUIDv7 is `ID_NOT_UUIDV7`; a reference that is none stays
  `MESSAGE_INVALID`. The documented refusal orders of `CompleteMessage`,
  `FailMessage` and `CancelMessage` name `ARTIFACT_NOT_READY` before
  `STREAM_MISMATCH`.

### Removed

- **Breaking:** `StoreMessage`, `NewMessage`, `UserMessage`, `AiMessage`,
  `AiAuthor`, `Block`, `BlockBody`, `LibraryBlock`, `Item`, `StepItem`,
  `ToolResultsItem`, `Citation`, `ChunkPart`, `LibraryEvent`, `BlockKind`,
  `LibraryValueError` and `MESSAGE_CONTENT_ACCUMULATOR` at the crate root
  (the 0.4 store forms live on under `v1`).

### Unchanged

- Thread commands, `CompleteMessage`, `FailMessage`, `CancelMessage`,
  `DeleteMessage`, `StreamSeal`, the four answer events, `ReasonCode`,
  `MessageStatus`, the members KV value, `TitleJobConfig`.

## 0.4.0 - 2026-10-20

### Added

- `EditMessage` (`message.edit`): `message_id`, `thread_id`, a required
  `acting_user_id`, `expected_version` and the new `blocks`.
- `ResolveThread` (`thread.resolve`, with a required `acting_user_id`, the
  resolver) and `ReopenThread` (`thread.reopen`).
- `ReasonCode` variants `THREAD_RESOLVED`, `THREAD_ALREADY_RESOLVED`,
  `THREAD_NOT_RESOLVED`, `MESSAGE_NOT_EDITABLE`, `VERSION_CONFLICT` (its
  refusal names `current_version` and `expected_version` in `params`).

### Compatibility

- `ReasonCode` is a closed enum: a consumer built on 0.3.x fails to decode a
  `thread.refused` / `message.refused` carrying one of the new codes. Every
  service that reads Threads' refusals must move to 0.4.0 before it sends the
  new commands — and before Threads 0.4 can refuse its `message.store` or
  `message.delete` with `THREAD_RESOLVED`.
- **Rolling upgrade.** While 0.3.1 and 0.4 pods run side by side, a 0.3.1 pod
  knows no resolution: it may accept a `message.store` or `message.delete` on a
  thread a 0.4 pod resolved. Nothing is corrupted (the resolution columns are
  untouched and the message is stored or deleted as on an open thread); the
  window closes when the last 0.3.1 pod is gone.
- **NATS permissions.** The commanding services' publish permissions must allow
  the three new command subjects: `integration.cmd.threads.message.edit.v1`,
  `integration.cmd.threads.thread.resolve.v1` and
  `integration.cmd.threads.thread.reopen.v1`.

### Changed

- `ORIGIN_BLOCK_REQUIRED`, `ID_NOT_UUIDV7` and `RESOURCE_KEY_INVALID` are named
  by the specification: their documentation loses the *proposed* mark. No
  wire change.

## 0.3.1 - 2026-10-17

- Dependency re-pin only. The contract is unchanged: coordinates, payload
  shapes, the chunk format and the error vocabulary are byte-identical to 0.3.0.
- `CommandCoords`, `EventCoords` and the other `br-core-integration` types the
  crate names are those of `br-core-integration/v0.1.0`, pinned at the per-crate
  tag instead of the legacy workspace tag `v1.3.0`. A platform consumer on
  `br-service-engine` 0.4.2 pins `contract-threads/v0.3.1` together with the
  per-crate tags and resolves one copy of each type; a consumer still on
  `v1.3.0` keeps `contract-threads/v0.3.0`.

## 0.3.0

### Added

- `LibraryEvent`: one stream event of the library carried as the library's
  JSON, as `LibraryBlock` carries a block — `of(&StreamEvent)` writes it (the
  same JSON value `br-llm-messages` 0.3 serialized, pinned per event),
  `from_json` takes it raw, `to_event()` reads it by the library's rules
  without copying, `into_event()` consuming it.
- `MessageInvalidError` (`invalid`): the vocabulary of a `MESSAGE_INVALID`
  refusal's `error` param, `#[non_exhaustive]`, with its wire literals
  (`as_str`, `parse`, serde) — the code of each of the library's 38 refusals
  (`of_library`, `library_refusal` for one of a later version) and of
  Threads' own rules.
- `LibraryValueError`: why the contract cannot write a library value
  (`UnsupportedAssistantBlock`, `UnsupportedStreamEvent`, `Encode`).

### Changed

- **Breaking:** `contract_threads::llm` re-exports `br-llm-messages` v0.5.0
  (was v0.3.0); the stored schema is `br-llm-messages/3`. Its breaking changes
  reach every consumer naming the library through the contract: types are
  reached from the crate root only; `MessageError`, `StreamEvent`, `BlockKind`
  and `AssistantBlock` are `#[non_exhaustive]`; `UserInput::new` takes an
  `InputId` first; tool names, tool call ids and tool results follow stricter
  rules; `StreamEvent` is no longer `Serialize`. See the library's changelog
  for 0.4.0 and 0.5.0.
- **Breaking:** `ChunkPart::StepEvent::event` is a `LibraryEvent` instead of a
  `StreamEvent`, the library no longer serializing stream events. The wire is
  unchanged: the event is the same JSON under `event`, and `seal_hash` gives
  the same digest. A chunk whose event the library refuses (an invalid tool
  name, say) now decodes, for Threads to fail its message with the library's
  reason.
- **Breaking:** `BlockBody::assistant` returns a `LibraryValueError`, and
  refuses an `AssistantBlock` a later library adds
  (`UnsupportedAssistantBlock`) until the contract names its kind.
- `LibraryBlock::to_user`, `to_assistant` and `to_tool_result` read the JSON
  without copying it.
- The documentation of the content and the chunk format names
  `br-llm-messages/3`.

## 0.2.0

### Added

- `ReasonCode::TitleEmpty` (`TITLE_EMPTY`): a title of no character.
- `ThreadTitleError` (`Empty`, `TooLong(TitleTooLong)`), displayed as its
  reason code, with `reason_code()`; `ThreadTitle::MIN_CHARS` (1).

### Changed

- **Breaking:** `ThreadTitle::parse` refuses an empty title and returns
  `Result<ThreadTitle, ThreadTitleError>` instead of
  `Result<ThreadTitle, TitleTooLong>`. `TitleTooLong` is unchanged and rides in
  `ThreadTitleError::TooLong`; a caller matching it moves to that variant (or to
  `reason_code()`). A caller matching `ReasonCode` exhaustively gains the
  `TitleEmpty` arm.
- The `thread.create` and `thread.set_title` documentation names `TITLE_EMPTY`
  among their refusals.

## 0.1.0

### Added

- The published language of Threads 0.1:
  - thread commands (`integration.cmd.threads.thread.{create, add_members,
    remove_members, add_resource_ids, remove_resource_ids, set_title, close,
    delete}.v1`) and message commands (`integration.cmd.threads.message.{store,
    complete, fail, cancel, delete}.v1`), with their coordinates and envelope
    `command_type`;
  - the one answer per command: `integration.evt.threads.{thread|message}.
    {confirmed|refused}.v1`, a refusal carrying a `ReasonCode` and structured
    `params`;
  - the `threads.members.{thread_id}` KV value (`PublishedThreadMembers`), its
    prefix, manifest key and wire version;
  - the content model: blocks (`Block`: the library's JSON for the
    `br-llm-messages/2` kinds, typed content for Threads' `ARTIFACT`,
    `THREAD_REFERENCE`, `JOB_REFERENCE`, `CITATION`, `ERROR`, `WARNING`) and
    items (`STEP`, `TOOL_RESULTS`);
  - the message stream: `Chunk` (`STEP_EVENT`, `TOOL_RESULTS`, `BLOCK`, each
    naming its item), the lane-A `ChunkFrame`, its subject and `Nats-Msg-Id`,
    and `seal_hash`, the digest a seal declares (keys ordered as the engine
    reads a chunk back);
  - `TitleJobConfig`, the configuration of the title Job and the names of the
    runner operations;
  - value objects: `ThreadTitle` (at most 200 characters), `SealDigest`;
  - the reason codes `RESOURCE_KEY_INVALID` (proposed: a blank resource key) and
    `ID_NOT_UUIDV7` (proposed: a caller-minted thread, message or block id that
    is not a UUIDv7);
  - `message.store` names its refusals: `MESSAGE_NOT_FOUND` for a parent nobody
    stored, `MESSAGE_INVALID` for a parent of another thread;
    statuses and kinds with a total wire mapping;
  - `br-llm-messages` v0.3.0 re-exported as `contract_threads::llm`.
