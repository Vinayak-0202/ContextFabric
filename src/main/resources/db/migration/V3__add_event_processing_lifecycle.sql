ALTER TABLE raw_events
DROP CONSTRAINT chk_raw_events_status;

ALTER TABLE raw_events
    ADD COLUMN attempt_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN available_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,
    ADD COLUMN lease_until TIMESTAMPTZ,
    ADD COLUMN completed_at TIMESTAMPTZ,
    ADD COLUMN last_error_code VARCHAR(100);

ALTER TABLE raw_events
ADD CONSTRAINT chk_raw_events_status
CHECK (
    status IN (
        'RECEIVED',
        'PROCESSING',
        'RETRY_WAIT',
        'COMPLETED',
        'DEAD_LETTER'
    )
);

ALTER TABLE raw_events
ADD CONSTRAINT chk_raw_events_attempt_count
CHECK (attempt_count >= 0);

ALTER TABLE raw_events
ADD CONSTRAINT chk_raw_events_lease
CHECK (
    (status = 'PROCESSING' AND lease_until IS NOT NULL)
    OR
    (status <> 'PROCESSING' AND lease_until IS NULL)
);

ALTER TABLE raw_events
ADD CONSTRAINT chk_raw_events_completion
CHECK (
    (status = 'COMPLETED' AND completed_at IS NOT NULL)
    OR
    (status <> 'COMPLETED' AND completed_at IS NULL)
);

CREATE INDEX idx_raw_events_ready
ON raw_events (available_at, received_at, id)
WHERE status IN ('RECEIVED', 'RETRY_WAIT');

CREATE INDEX idx_raw_events_expired_leases
ON raw_events (lease_until, id)
WHERE status = 'PROCESSING';