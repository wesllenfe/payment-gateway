CREATE TABLE merchants (
    id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    name         TEXT        NOT NULL,
    api_key_hash BYTEA       NOT NULL UNIQUE CHECK (octet_length(api_key_hash) = 32),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE payments (
    id              UUID        PRIMARY KEY,
    merchant_id     UUID        NOT NULL REFERENCES merchants (id),
    amount_in_cents BIGINT      NOT NULL CHECK (amount_in_cents > 0),
    currency        TEXT        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    status          TEXT        NOT NULL CHECK (status IN ('PENDING', 'APPROVED', 'DECLINED', 'EXPIRED')),
    decline_reasons TEXT[]      NOT NULL DEFAULT '{}',
    created_at      TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL
);

CREATE INDEX payments_merchant_created_at_id_idx
    ON payments (merchant_id, created_at DESC, id DESC);

CREATE TABLE payment_events (
    id          BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payment_id  UUID        NOT NULL REFERENCES payments (id),
    from_status TEXT        CHECK (from_status IN ('PENDING', 'APPROVED', 'DECLINED', 'EXPIRED')),
    to_status   TEXT        NOT NULL CHECK (to_status IN ('PENDING', 'APPROVED', 'DECLINED', 'EXPIRED')),
    created_at  TIMESTAMPTZ NOT NULL
);

CREATE INDEX payment_events_payment_id_idx ON payment_events (payment_id, id);

CREATE TABLE idempotency_keys (
    merchant_id     UUID        NOT NULL REFERENCES merchants (id),
    idempotency_key TEXT        NOT NULL CHECK (char_length(idempotency_key) BETWEEN 1 AND 255),
    request_hash    BYTEA       NOT NULL CHECK (octet_length(request_hash) = 32),
    payment_id      UUID        NOT NULL REFERENCES payments (id) DEFERRABLE INITIALLY DEFERRED,
    response_status SMALLINT,
    response_body   JSON,
    created_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (merchant_id, idempotency_key),
    CHECK ((response_status IS NULL) = (response_body IS NULL))
);
