CREATE TABLE user_events (
    occured_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    user_id INTEGER NOT NULL,
    event_type SMALLINT NOT NULL
);
