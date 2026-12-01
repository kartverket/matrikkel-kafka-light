-- Gives compaction (Cleanup.compactBatch) an index lookup for "is there a newer row with the same record_key?".
-- Without it the EXISTS check scans the whole topic for every candidate row, which on large topics makes a single
-- cleanup batch run for days. The index that covered this was lost in V1_3.
--
-- Not CONCURRENTLY: that requires Flyway to hold its migration lock as a session lock, which is not safe behind
-- PgBouncer in transaction mode. A plain CREATE INDEX blocks writes to records while it builds, so in environments
-- with a lot of data the index should be created manually with CONCURRENTLY before deploy. IF NOT EXISTS then
-- makes this migration a no-op.
CREATE INDEX IF NOT EXISTS records_topic_record_key_sequence_idx
    ON records (topic, record_key, sequence);
