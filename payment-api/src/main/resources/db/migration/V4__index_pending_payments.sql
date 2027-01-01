CREATE INDEX payments_pending_created_at_idx ON payments (created_at) WHERE status = 'PENDING';
