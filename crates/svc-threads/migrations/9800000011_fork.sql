-- Threads 0.14: a thread is forked from one of its messages.
--
-- A fork names the thread it was copied from and the message it was taken at,
-- set together at its creation and never changed. No foreign key: a fork
-- survives the deletion of its origin and the erasure of that message, its
-- origin then leading nowhere. The origin of a fork is not the parent of a
-- child thread (`parent_thread_id`, `origin_block_id`): a thread may be either,
-- neither, or both.
ALTER TABLE threads.thread
    ADD COLUMN forked_from_thread_id uuid,
    ADD COLUMN forked_from_message_id uuid,
    ADD CONSTRAINT thread_fork_together
        CHECK ((forked_from_thread_id IS NULL) = (forked_from_message_id IS NULL));

-- The forks of a thread are listed, the oldest first (creation, then id), by
-- keyset pages, as its child threads are.
--
-- Not CONCURRENTLY: a migration runs in a transaction, and `migrate` runs while
-- no pod serves (the rollout is `Recreate`), so the write lock the build takes
-- blocks no one.
CREATE INDEX thread_fork_idx ON threads.thread (forked_from_thread_id, created_at, id)
    WHERE forked_from_thread_id IS NOT NULL;

-- An artifact copied into a fork shares the bytes of the artifact it copies:
-- one blob reference, held by several artifacts. The bytes go when the last
-- artifact holding them goes (the purge after a removal skips a reference some
-- artifact still holds). The index serves that check.
ALTER TABLE threads.artifact DROP CONSTRAINT artifact_blob_ref_key;
CREATE INDEX artifact_blob_ref_idx ON threads.artifact (blob_ref);
