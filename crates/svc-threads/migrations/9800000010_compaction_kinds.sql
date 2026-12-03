-- Threads 0.13.1: the entry kind and the block kind of the store admit what
-- the library records since br-llm-messages 2.2: a `compaction` entry (a
-- checkpoint of one agent's history) and a `compaction` content block (a
-- summary a provider returned inside a model response).
--
-- The lists are widened in place of the ones of 9800000005_llm_messages_2_records
-- (never edited): each CHECK is dropped and added again with the new kind. No
-- row changes. A unit test of the message slice holds each list to the
-- library's.

ALTER TABLE threads.message_entry DROP CONSTRAINT message_entry_kind_check;
ALTER TABLE threads.message_entry ADD CONSTRAINT message_entry_kind_check
    CHECK (kind IN (
        'human_message', 'agent_request', 'agent_mail', 'request_accepted',
        'queue_position', 'task_started', 'task_completed', 'task_failed',
        'runtime_notice', 'compaction', 'model_response', 'runtime_tool_results',
        'turn_closure'));

ALTER TABLE threads.entry_block DROP CONSTRAINT entry_block_kind_check;
ALTER TABLE threads.entry_block ADD CONSTRAINT entry_block_kind_check
    CHECK (kind IN (
        'text', 'image', 'structured_content', 'thinking', 'redacted_thinking',
        'compaction', 'runtime_tool_call', 'runtime_tool_result', 'provider_tool_call',
        'provider_tool_result', 'provider_tool_execution_record'));
