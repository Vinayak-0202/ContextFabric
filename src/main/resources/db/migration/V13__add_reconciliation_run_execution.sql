-- V12 named these two inline checks implicitly. Keep its completion timestamp check.
ALTER TABLE reconciliation_runs
    DROP CONSTRAINT reconciliation_runs_status_check,
    DROP CONSTRAINT reconciliation_runs_check3,
    ADD COLUMN execution_mode VARCHAR(20) NOT NULL DEFAULT 'MANUAL',
    ADD COLUMN next_attempt_at TIMESTAMPTZ,
    ADD COLUMN lease_token UUID,
    ADD COLUMN lease_until TIMESTAMPTZ,
    ADD COLUMN consecutive_failures INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    ADD COLUMN last_error_code VARCHAR(100),
    ADD CONSTRAINT reconciliation_runs_status_check
        CHECK (status IN ('RUNNING', 'COMPLETED', 'INCONCLUSIVE', 'FAILED')),
    ADD CONSTRAINT reconciliation_runs_reason_check
        CHECK ((status IN ('INCONCLUSIVE', 'FAILED')) = (reason IS NOT NULL)),
    ADD CONSTRAINT reconciliation_runs_mode_check
        CHECK (execution_mode IN ('MANUAL', 'AUTOMATIC')),
    ADD CONSTRAINT reconciliation_runs_attempt_check
        CHECK ((execution_mode = 'AUTOMATIC' AND status = 'RUNNING') = (next_attempt_at IS NOT NULL)),
    ADD CONSTRAINT reconciliation_runs_lease_check
        CHECK ((lease_token IS NULL) = (lease_until IS NULL)
               AND (lease_token IS NULL OR next_attempt_at IS NOT NULL)),
    ADD CONSTRAINT reconciliation_runs_manual_check
        CHECK (execution_mode <> 'MANUAL' OR
               (consecutive_failures = 0 AND last_error_code IS NULL AND status <> 'FAILED'));

CREATE INDEX idx_reconciliation_runs_due ON reconciliation_runs (next_attempt_at, id)
    WHERE execution_mode = 'AUTOMATIC' AND status = 'RUNNING';

CREATE UNIQUE INDEX uq_reconciliation_runs_active ON reconciliation_runs (tenant_id, source_id, stream_name)
    WHERE execution_mode = 'AUTOMATIC' AND status = 'RUNNING';
