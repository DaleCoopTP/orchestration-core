-- +goose Up
-- fair_rank interleaves runs: a new run starts at the rank being served now, so
-- its first tasks compete with the next tasks of older runs, not with their tail.
ALTER TABLE tasks
    ADD COLUMN fair_rank bigint NOT NULL DEFAULT 0,
    ADD CONSTRAINT tasks_fair_rank CHECK (fair_rank >= 0);

DROP INDEX tasks_pending_claim_idx;
-- next_attempt_at is a key column so that tasks in backoff are skipped inside the index.
CREATE INDEX tasks_pending_claim_idx ON tasks (kind, fair_rank, created_at, id, next_attempt_at) WHERE status = 'pending';

-- +goose Down
DROP INDEX tasks_pending_claim_idx;
CREATE INDEX tasks_pending_claim_idx ON tasks (kind, next_attempt_at, created_at, id) WHERE status = 'pending';
ALTER TABLE tasks DROP CONSTRAINT tasks_fair_rank, DROP COLUMN fair_rank;
