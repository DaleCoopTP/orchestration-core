-- +goose Up
-- One row per shared limit. next_at is the first slot nobody has reserved yet.
CREATE TABLE rate_limits (
    name text PRIMARY KEY,
    next_at timestamptz NOT NULL,
    CONSTRAINT rate_limits_name CHECK (btrim(name) <> '')
);

-- +goose Down
DROP TABLE rate_limits;
