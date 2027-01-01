CREATE TABLE processed_events (
    event_id     UUID        PRIMARY KEY,
    payment_id   UUID        NOT NULL REFERENCES payments (id),
    outcome      TEXT        NOT NULL CHECK (outcome IN ('APPLIED', 'IGNORED_NOT_PENDING')),
    processed_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX processed_events_payment_idx ON processed_events (payment_id);
