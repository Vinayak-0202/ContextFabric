CREATE TABLE reconciliation_runs (
    id UUID PRIMARY KEY,
    tenant_id VARCHAR(64) NOT NULL,
    source_id UUID NOT NULL,
    stream_name VARCHAR(100) NOT NULL,
    status VARCHAR(30) NOT NULL DEFAULT 'RUNNING'
        CHECK (status IN ('RUNNING', 'COMPLETED', 'INCONCLUSIVE')),
    target_cursor TEXT NOT NULL CHECK (target_cursor <> ''),
    target_checkpoint_revision BIGINT NOT NULL CHECK (target_checkpoint_revision > 0),
    next_scan_cursor TEXT,
    run_revision BIGINT NOT NULL DEFAULT 0 CHECK (run_revision >= 0),
    page_size INTEGER NOT NULL CHECK (page_size BETWEEN 1 AND 100),
    max_pages INTEGER NOT NULL CHECK (max_pages BETWEEN 1 AND 10000),
    pages_processed INTEGER NOT NULL DEFAULT 0 CHECK (pages_processed BETWEEN 0 AND max_pages),
    checked_count BIGINT NOT NULL DEFAULT 0 CHECK (checked_count >= 0),
    matched_count BIGINT NOT NULL DEFAULT 0 CHECK (matched_count >= 0),
    missing_count BIGINT NOT NULL DEFAULT 0 CHECK (missing_count >= 0),
    conflict_count BIGINT NOT NULL DEFAULT 0 CHECK (conflict_count >= 0),
    reason VARCHAR(100),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    completed_at TIMESTAMPTZ,
    FOREIGN KEY (tenant_id, source_id) REFERENCES source_connections (tenant_id, source_id),
    CHECK (checked_count = matched_count + missing_count + conflict_count),
    CHECK ((status = 'RUNNING') = (completed_at IS NULL)),
    CHECK ((status = 'INCONCLUSIVE') = (reason IS NOT NULL)),
    CHECK ((pages_processed = 0) = (next_scan_cursor IS NULL)),
    CHECK (status <> 'COMPLETED' OR (next_scan_cursor IS NOT NULL AND next_scan_cursor = target_cursor))
);

CREATE TABLE reconciliation_scan_pages (
    run_id UUID NOT NULL REFERENCES reconciliation_runs (id),
    page_no INTEGER NOT NULL CHECK (page_no > 0),
    request_cursor TEXT,
    next_cursor TEXT NOT NULL,
    checked_count INTEGER NOT NULL CHECK (checked_count BETWEEN 0 AND 100),
    matched_count INTEGER NOT NULL CHECK (matched_count >= 0),
    missing_count INTEGER NOT NULL CHECK (missing_count >= 0),
    conflict_count INTEGER NOT NULL CHECK (conflict_count >= 0),
    observed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, page_no),
    UNIQUE NULLS NOT DISTINCT (run_id, request_cursor),
    CHECK ((page_no = 1) = (request_cursor IS NULL)),
    CHECK (checked_count = matched_count + missing_count + conflict_count)
);

CREATE TABLE reconciliation_run_events (
    run_id UUID NOT NULL,
    external_event_id VARCHAR(200) COLLATE "C" NOT NULL,
    page_no INTEGER NOT NULL,
    outcome VARCHAR(20) NOT NULL CHECK (outcome IN ('MATCHED', 'MISSING', 'CONFLICT')),
    PRIMARY KEY (run_id, external_event_id),
    FOREIGN KEY (run_id, page_no) REFERENCES reconciliation_scan_pages (run_id, page_no)
);

CREATE INDEX idx_reconciliation_discrepancies ON reconciliation_run_events (run_id, external_event_id)
    WHERE outcome <> 'MATCHED';
