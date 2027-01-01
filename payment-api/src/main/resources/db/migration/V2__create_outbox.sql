CREATE TABLE outbox_events (
    position     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id     UUID        NOT NULL UNIQUE,
    aggregate_id UUID        NOT NULL,
    topic        TEXT        NOT NULL,
    payload      JSON        NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL,
    sent_at      TIMESTAMPTZ,
    CONSTRAINT outbox_events_sent_after_created CHECK (sent_at IS NULL OR sent_at >= created_at)
);

CREATE INDEX outbox_events_unsent_idx ON outbox_events (position) WHERE sent_at IS NULL;
