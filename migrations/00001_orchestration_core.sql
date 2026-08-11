-- +goose Up
CREATE TABLE runs (
    id uuid PRIMARY KEY,
    status text NOT NULL,
    idempotency_key text NOT NULL UNIQUE,
    request_hash bytea NOT NULL,
    profile_key text NOT NULL,
    profile_version text NOT NULL,
    profile_snapshot jsonb NOT NULL,
    seed_root bytea NOT NULL,
    manifest_hash bytea NOT NULL,
    failure_stage text,
    failure_code text,
    finalization_worker text,
    finalization_token bigint NOT NULL DEFAULT 0,
    finalization_lease_expires_at timestamptz,
    finalization_attempts integer NOT NULL DEFAULT 0,
    finalization_recovery_token bigint NOT NULL DEFAULT 0,
    max_finalization_attempts integer NOT NULL DEFAULT 3,
    next_finalization_at timestamptz,
    final_digest bytea,
    created_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    started_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    completed_at timestamptz,
    CONSTRAINT runs_identity_values CHECK (
        btrim(idempotency_key) <> '' AND
        btrim(profile_key) <> '' AND
        btrim(profile_version) <> ''
    ),
    CONSTRAINT runs_status CHECK (status IN ('running', 'aggregating', 'completed', 'failed')),
    CONSTRAINT runs_request_hash_length CHECK (octet_length(request_hash) = 32),
    CONSTRAINT runs_profile_snapshot_object CHECK (jsonb_typeof(profile_snapshot) = 'object'),
    CONSTRAINT runs_seed_root_length CHECK (octet_length(seed_root) = 32),
    CONSTRAINT runs_manifest_hash_length CHECK (octet_length(manifest_hash) = 32),
    CONSTRAINT runs_failure_pair CHECK (
        (failure_stage IS NULL AND failure_code IS NULL) OR
        (
            failure_stage IS NOT NULL AND
            failure_code IS NOT NULL AND
            failure_stage IN ('validation', 'dialogue', 'judge', 'queue', 'finalization') AND
            failure_code COLLATE "C" ~ '^[a-z0-9_]{1,64}$' AND
            failure_code COLLATE "C" !~ '[^a-z0-9_]'
        )
    ),
    CONSTRAINT runs_finalization_budget CHECK (
        finalization_token >= 0 AND
        finalization_attempts >= 0 AND
        finalization_token = finalization_attempts::bigint AND
        finalization_recovery_token >= 0 AND
        max_finalization_attempts > 0 AND
        finalization_attempts <= max_finalization_attempts
    ),
    CONSTRAINT runs_finalization_lease_shape CHECK (
        (finalization_worker IS NULL AND finalization_lease_expires_at IS NULL) OR
        (finalization_worker IS NOT NULL AND btrim(finalization_worker) <> '' AND finalization_lease_expires_at IS NOT NULL AND finalization_token > 0 AND finalization_attempts > 0)
    ),
    CONSTRAINT runs_final_digest_length CHECK (final_digest IS NULL OR octet_length(final_digest) = 32),
    CONSTRAINT runs_timestamp_order CHECK (
        started_at >= created_at AND
        (completed_at IS NULL OR completed_at >= started_at)
    ),
    CONSTRAINT runs_state_shape CHECK (
        (status = 'running' AND finalization_attempts = 0 AND finalization_recovery_token = 0 AND completed_at IS NULL AND failure_stage IS NULL AND finalization_worker IS NULL AND next_finalization_at IS NOT NULL AND final_digest IS NULL) OR
        (status = 'aggregating' AND finalization_attempts > 0 AND completed_at IS NULL AND failure_stage IS NULL AND next_finalization_at IS NOT NULL AND final_digest IS NULL) OR
        (status = 'completed' AND finalization_attempts > 0 AND completed_at IS NOT NULL AND failure_stage IS NULL AND finalization_worker IS NULL AND next_finalization_at IS NULL AND final_digest IS NOT NULL) OR
        (status = 'failed' AND finalization_attempts > 0 AND completed_at IS NOT NULL AND failure_stage IS NOT NULL AND finalization_worker IS NULL AND next_finalization_at IS NULL AND final_digest IS NOT NULL)
    ),
    UNIQUE (id, status),
    UNIQUE (id, status, final_digest)
);

CREATE TABLE run_items (
    id uuid PRIMARY KEY,
    run_id uuid NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    ordinal bigint NOT NULL,
    sample_index bigint NOT NULL,
    item_seed bytea NOT NULL,
    status text NOT NULL,
    failure_stage text,
    failure_code text,
    created_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    dialogue_completed_at timestamptz,
    completed_at timestamptz,
    CONSTRAINT run_items_ordinal_zero_based CHECK (ordinal >= 0),
    CONSTRAINT run_items_sample_index_zero_based CHECK (sample_index >= 0),
    CONSTRAINT run_items_seed_length CHECK (octet_length(item_seed) = 32),
    CONSTRAINT run_items_status CHECK (status IN ('pending', 'dialogue_done', 'scored', 'failed')),
    CONSTRAINT run_items_failure_pair CHECK (
        (failure_stage IS NULL AND failure_code IS NULL) OR
        (
            failure_stage IS NOT NULL AND
            failure_code IS NOT NULL AND
            failure_stage IN ('validation', 'dialogue', 'judge', 'queue', 'finalization') AND
            failure_code COLLATE "C" ~ '^[a-z0-9_]{1,64}$' AND
            failure_code COLLATE "C" !~ '[^a-z0-9_]'
        )
    ),
    CONSTRAINT run_items_timestamp_order CHECK (
        (dialogue_completed_at IS NULL OR dialogue_completed_at >= created_at) AND
        (completed_at IS NULL OR completed_at >= created_at) AND
        (dialogue_completed_at IS NULL OR completed_at IS NULL OR completed_at >= dialogue_completed_at)
    ),
    CONSTRAINT run_items_state_shape CHECK (
        (status = 'pending' AND failure_stage IS NULL AND dialogue_completed_at IS NULL AND completed_at IS NULL) OR
        (status = 'dialogue_done' AND failure_stage IS NULL AND dialogue_completed_at IS NOT NULL AND completed_at IS NULL) OR
        (status = 'scored' AND failure_stage IS NULL AND dialogue_completed_at IS NOT NULL AND completed_at IS NOT NULL) OR
        (status = 'failed' AND failure_stage IS NOT NULL AND completed_at IS NOT NULL)
    ),
    UNIQUE (run_id, ordinal),
    UNIQUE (run_id, sample_index),
    UNIQUE (id, run_id)
);

CREATE TABLE tasks (
    id uuid PRIMARY KEY,
    kind text NOT NULL,
    run_id uuid NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    run_item_id uuid NOT NULL,
    dialogue_id uuid,
    status text NOT NULL,
    attempts integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL,
    lease_token bigint NOT NULL DEFAULT 0,
    leased_worker text,
    lease_started_at timestamptz,
    lease_expires_at timestamptz,
    terminal_worker text,
    next_attempt_at timestamptz,
    last_error_stage text,
    last_error_code text,
    terminal_at timestamptz,
    terminal_digest bytea,
    created_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    CONSTRAINT tasks_kind CHECK (kind IN ('dialogue', 'judge')),
    CONSTRAINT tasks_dialogue_identity_shape CHECK (
        (kind = 'dialogue' AND dialogue_id IS NULL) OR
        (kind = 'judge' AND dialogue_id IS NOT NULL)
    ),
    CONSTRAINT tasks_status CHECK (status IN ('pending', 'leased', 'done', 'failed', 'dead_letter')),
    CONSTRAINT tasks_attempt_budget CHECK (
        attempts >= 0 AND
        max_attempts > 0 AND
        attempts <= max_attempts AND
        lease_token = attempts::bigint
    ),
    CONSTRAINT tasks_lease_shape CHECK (
        (leased_worker IS NULL AND lease_started_at IS NULL AND lease_expires_at IS NULL) OR
        (leased_worker IS NOT NULL AND btrim(leased_worker) <> '' AND lease_started_at IS NOT NULL AND lease_expires_at IS NOT NULL AND lease_expires_at > lease_started_at)
    ),
    CONSTRAINT tasks_terminal_worker_value CHECK (terminal_worker IS NULL OR btrim(terminal_worker) <> ''),
    CONSTRAINT tasks_error_pair CHECK (
        (last_error_stage IS NULL AND last_error_code IS NULL) OR
        (
            last_error_stage IS NOT NULL AND
            last_error_code IS NOT NULL AND
            last_error_stage IN ('validation', 'dialogue', 'judge', 'queue', 'finalization') AND
            last_error_code COLLATE "C" ~ '^[a-z0-9_]{1,64}$' AND
            last_error_code COLLATE "C" !~ '[^a-z0-9_]'
        )
    ),
    CONSTRAINT tasks_terminal_digest_length CHECK (terminal_digest IS NULL OR octet_length(terminal_digest) = 32),
    CONSTRAINT tasks_timestamp_order CHECK (
        updated_at >= created_at AND
        (lease_started_at IS NULL OR lease_started_at >= created_at) AND
        (terminal_at IS NULL OR terminal_at >= created_at)
    ),
    CONSTRAINT tasks_state_shape CHECK (
        (status = 'pending' AND attempts < max_attempts AND leased_worker IS NULL AND terminal_worker IS NULL AND next_attempt_at IS NOT NULL AND terminal_at IS NULL AND terminal_digest IS NULL) OR
        (status = 'leased' AND attempts > 0 AND lease_token > 0 AND leased_worker IS NOT NULL AND terminal_worker IS NULL AND next_attempt_at IS NULL AND terminal_at IS NULL AND terminal_digest IS NULL) OR
        (status = 'done' AND attempts > 0 AND leased_worker IS NULL AND terminal_worker IS NOT NULL AND next_attempt_at IS NULL AND last_error_stage IS NULL AND terminal_at IS NOT NULL AND terminal_digest IS NOT NULL) OR
        (status = 'failed' AND attempts > 0 AND leased_worker IS NULL AND terminal_worker IS NOT NULL AND next_attempt_at IS NULL AND last_error_stage IS NOT NULL AND terminal_at IS NOT NULL AND terminal_digest IS NOT NULL) OR
        (status = 'dead_letter' AND attempts = max_attempts AND leased_worker IS NULL AND terminal_worker IS NOT NULL AND next_attempt_at IS NULL AND last_error_stage IS NOT NULL AND terminal_at IS NOT NULL AND terminal_digest IS NOT NULL)
    ),
    CONSTRAINT tasks_run_item_identity_fkey FOREIGN KEY (run_item_id, run_id) REFERENCES run_items(id, run_id) ON DELETE CASCADE,
    UNIQUE (kind, run_item_id),
    UNIQUE (id, run_id, run_item_id),
    UNIQUE (id, run_id, run_item_id, kind),
    UNIQUE (id, run_id, run_item_id, kind, status),
    UNIQUE (id, run_id, run_item_id, kind, status, attempts),
    UNIQUE (id, run_id, run_item_id, kind, status, attempts, terminal_digest),
    UNIQUE (id, run_id, run_item_id, kind, status, terminal_digest)
);

CREATE TABLE dialogues (
    id uuid PRIMARY KEY,
    run_id uuid NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    run_item_id uuid NOT NULL,
    dialogue_task_id uuid NOT NULL UNIQUE,
    dialogue_task_kind text GENERATED ALWAYS AS ('dialogue'::text) STORED,
    dialogue_task_status text GENERATED ALWAYS AS ('done'::text) STORED,
    successful_attempt integer NOT NULL,
    transcript_version text NOT NULL,
    transcript jsonb NOT NULL,
    transcript_digest bytea NOT NULL,
    stop_reason text NOT NULL,
    completed_turn_pairs integer NOT NULL,
    completed_at timestamptz NOT NULL,
    CONSTRAINT dialogues_values CHECK (
        successful_attempt > 0 AND
        btrim(transcript_version) <> '' AND
        btrim(stop_reason) <> '' AND
        completed_turn_pairs > 0
    ),
    CONSTRAINT dialogues_transcript_object CHECK (jsonb_typeof(transcript) = 'object'),
    CONSTRAINT dialogues_transcript_digest_length CHECK (octet_length(transcript_digest) = 32),
    CONSTRAINT dialogues_run_item_identity_fkey FOREIGN KEY (run_item_id, run_id) REFERENCES run_items(id, run_id) ON DELETE CASCADE,
    CONSTRAINT dialogues_task_identity_fkey FOREIGN KEY (dialogue_task_id, run_id, run_item_id, dialogue_task_kind, dialogue_task_status, successful_attempt, transcript_digest) REFERENCES tasks(id, run_id, run_item_id, kind, status, attempts, terminal_digest) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    UNIQUE (run_item_id),
    UNIQUE (id, run_item_id, run_id)
);

ALTER TABLE tasks
    ADD CONSTRAINT tasks_dialogue_identity_fkey
    FOREIGN KEY (dialogue_id, run_item_id, run_id)
    REFERENCES dialogues(id, run_item_id, run_id)
    ON DELETE CASCADE;

CREATE TABLE evaluations (
    id uuid PRIMARY KEY,
    run_id uuid NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    run_item_id uuid NOT NULL,
    judge_task_id uuid NOT NULL UNIQUE,
    judge_task_kind text GENERATED ALWAYS AS ('judge'::text) STORED,
    judge_task_status text GENERATED ALWAYS AS ('done'::text) STORED,
    dialogue_id uuid NOT NULL,
    response_version text NOT NULL,
    validated_response jsonb NOT NULL,
    response_digest bytea NOT NULL,
    verdict text NOT NULL,
    score_basis_points integer NOT NULL,
    completed_at timestamptz NOT NULL,
    CONSTRAINT evaluations_values CHECK (btrim(response_version) <> ''),
    CONSTRAINT evaluations_response_object CHECK (jsonb_typeof(validated_response) = 'object'),
    CONSTRAINT evaluations_response_digest_length CHECK (octet_length(response_digest) = 32),
    CONSTRAINT evaluations_verdict CHECK (verdict IN ('pass', 'fail')),
    CONSTRAINT evaluations_score CHECK (
        (verdict = 'pass' AND score_basis_points = 10000) OR
        (verdict = 'fail' AND score_basis_points = 0)
    ),
    CONSTRAINT evaluations_run_item_identity_fkey FOREIGN KEY (run_item_id, run_id) REFERENCES run_items(id, run_id) ON DELETE CASCADE,
    CONSTRAINT evaluations_task_identity_fkey FOREIGN KEY (judge_task_id, run_id, run_item_id, judge_task_kind, judge_task_status, response_digest) REFERENCES tasks(id, run_id, run_item_id, kind, status, terminal_digest) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    CONSTRAINT evaluations_dialogue_identity_fkey FOREIGN KEY (dialogue_id, run_item_id, run_id) REFERENCES dialogues(id, run_item_id, run_id) ON DELETE CASCADE,
    UNIQUE (run_item_id),
    UNIQUE (dialogue_id)
);

CREATE TABLE run_results (
    run_id uuid PRIMARY KEY,
    terminal_status text NOT NULL,
    summary_version text NOT NULL,
    summary jsonb NOT NULL,
    digest bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    CONSTRAINT run_results_status CHECK (terminal_status IN ('completed', 'failed')),
    CONSTRAINT run_results_values CHECK (btrim(summary_version) <> ''),
    CONSTRAINT run_results_summary_object CHECK (jsonb_typeof(summary) = 'object'),
    CONSTRAINT run_results_digest_length CHECK (octet_length(digest) = 32),
    CONSTRAINT run_results_run_status_fkey FOREIGN KEY (run_id, terminal_status, digest) REFERENCES runs(id, status, final_digest) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED
);

CREATE INDEX tasks_pending_claim_idx ON tasks (kind, next_attempt_at, created_at, id) WHERE status = 'pending';
CREATE INDEX tasks_leased_expiry_idx ON tasks (lease_expires_at, id) WHERE status = 'leased';
CREATE INDEX tasks_run_kind_status_idx ON tasks (run_id, kind, status);
CREATE INDEX run_items_run_status_idx ON run_items (run_id, status);
CREATE INDEX runs_finalization_scan_idx ON runs (next_finalization_at, created_at, id) WHERE status IN ('running', 'aggregating');

-- +goose Down
DROP TABLE run_results;
DROP TABLE evaluations;
ALTER TABLE tasks DROP CONSTRAINT tasks_dialogue_identity_fkey;
DROP TABLE dialogues;
DROP TABLE tasks;
DROP TABLE run_items;
DROP TABLE runs;
