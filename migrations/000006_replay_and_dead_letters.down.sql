DROP INDEX IF EXISTS deliveries_replay_of_idx;
ALTER TABLE deliveries DROP CONSTRAINT IF EXISTS deliveries_dismissed_only_failed;
ALTER TABLE deliveries DROP COLUMN IF EXISTS dismissed_at;
ALTER TABLE deliveries DROP CONSTRAINT IF EXISTS deliveries_replay_batch_fk;
ALTER TABLE deliveries DROP COLUMN IF EXISTS replay_batch_id;
DROP TABLE IF EXISTS replay_batches;
