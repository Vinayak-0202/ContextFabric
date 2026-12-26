# Day 25 · Durable multi-page reconciliation (M8c)

A RetailCo sync can receive 101, skip 102 and then store 103. A one-page preview can no longer reach the live checkpoint. A durable run can replay both pages and record exactly which receipts were present.

## Try the restart lab

With Docker running, execute the isolated integration tests in PowerShell.

```powershell
.\mvnw.cmd -Dtest=ReconciliationRunTests test
```

For a real restart use the [Day 25 Postman collection](../requests/day25-reconciliation-runs.postman_collection.json). It has two folders. Run them separately.

1. Use a fresh local lab database. Follow the [Day 21 setup](DAY21_PROVIDER_ACCOUNTS.md) through folder A and configure the local grants. Keep the app on loopback pending caller authentication.
2. Replace the Day 21 mock startup block with the PowerShell below. It starts the [Day 24 mock](DAY24_RECOVERY.md) in `omit-102-once` mode and shares disposable credentials with the app. Use the default customer page size of 2.

```powershell
$env:CF_PROVIDER_TOKEN_MOCK_RETAIL_TOKEN = [guid]::NewGuid().ToString('N')
$env:CF_PROVIDER_TOKEN_MOCK_SHOP_TOKEN = [guid]::NewGuid().ToString('N')
$env:CONTEXTFABRIC_CONNECTOR_SCHEDULING_ENABLED = 'false'
$env:CONTEXTFABRIC_PROCESSING_ENABLED = 'false'
$mock = Start-Process -FilePath java -ArgumentList 'src/test/java/com/contextfabric/connector/MockCrmServer.java','9090','omit-102-once','normal' -WindowStyle Hidden -PassThru
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\start-local.ps1
```

3. Run Day 21 folder B once to register the sources. Skip folders C and D. Set the Day 25 collection variables `providerBaseUrl`, `retailTenantId` and `retailSourceId`. Send the requests in **A - Before restart** in order, exactly once. The start request saves `day25RunId`. Confirm this variable holds the returned UUID before running folder B. For a second Newman process, pass the returned UUID with `--env-var "day25RunId=<UUID>"`. The first two requests perform real sync writes.
4. Stop only Spring Boot with Ctrl+C. Keep PostgreSQL, the mock and the PowerShell session. Relaunch the last command above. Send **B - After restart**. Its first request must show the saved progress. A deliberate stale step must return 409 before the valid step continues. After the lab stop the app and then stop the test mock with `Stop-Process -Id $mock.Id`.
5. Leave the missing event in place. These routes record observations only. No repair is triggered.

| Time | Status | Target revision | Run revision | Pages | Checked | Matched | Missing | Conflicts |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Created | RUNNING | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| First step and after restart | RUNNING | 2 | 1 | 1 | 2 | 1 | 1 | 0 |
| Second step | COMPLETED | 2 | 2 | 2 | 3 | 2 | 1 | 0 |

## API contract

Use this base path for the MOCK_CRM customer stream.

```text
/api/v1/tenants/{tenantId}/sources/{sourceId}/sync/customer-changes/reconciliation
```

| Method and path | What it does |
| --- | --- |
| `POST /runs` | Empty body. Returns 201, captures the existing initialized checkpoint and creates a separate run. No provider request. |
| `POST /runs/{runId}/step` | Send `{"expectedRunRevision":0}` for the first page. Use the returned run revision for the next request. Each accepted attempt fetches one historical page. |
| `GET /runs/{runId}` | Reads persisted status, counters and revision. No provider request. |
| `GET /runs/{runId}/discrepancies?limit=50` | Reads missing and conflicting IDs in ascending external ID order, with page numbers starting at 1. No provider request. |

Use a limit from 1 through 100. When the response includes `nextAfter`, URL-encode that external ID and send it as `after` for the next page. The bound is exclusive. A later step may add IDs before a previously seen key. Restart discrepancy pagination from the beginning after completion. Only a completed run has `provisional: false`.

## Recovery and stopping rules

The **live cursor** belongs to normal sync. Each run saves an immutable **target cursor** and checkpoint revision. Its **scan cursor** starts at null and advances only when a page commits. The API keeps provider cursors private and compares them only for exact equality. New runs use `contextfabric.crm.page-size` (1–100) and `contextfabric.reconciliation.max-pages` (default 100, range 1–10,000). Both settings persist with each run.

| Result | Meaning and action |
| --- | --- |
| 409 before creation | Run a normal sync to establish a checkpoint. |
| 409 on step | Read progress. Another request may have committed the page, or the run may already be terminal. |
| 429, timeout or upstream error | Progress stays unchanged. Respect `Retry-After` where supplied and retry from the stored revision after the provider recovers. |
| `COMPLETED` | The page ended at the captured target. It wins even when more history is available or this was the last budgeted page. |
| `INCONCLUSIVE` with `END_OF_HISTORY` or `PAGE_LIMIT_REACHED` | The final valid page was recorded. No target match was found. Review provider history and the page budget before starting another run. |
| `INCONCLUSIVE` with `CURSOR_CYCLE` or `DUPLICATE_EVENT_ID` | The invalid traversal ended the run. Revision advanced once for the state change. The rejected page contributed no events, counters or cursor advancement. |

If a client loses the HTTP response, fetch progress before retrying. This milestone is caller-driven. Restarting the application restores access to committed state. A client still issues the next step.

## Transaction boundaries and debugging

The service validates access and revision, then performs the authenticated provider call under the shared quota. The writer starts a short Read Committed transaction afterwards. It locks the run row, checks revision and cursor again, checks for previous IDs and cursor cycles, and loads the page's receipts in one scoped query. The same comparison code serves preview and durable runs. A batch insert saves the observations. Page, events, counters, revision, status and cursor commit together.

Two step attempts can spend two permits. The lock and revision check let only one commit. PostgreSQL's unique constraint with `NULLS NOT DISTINCT` also covers the null request cursor of page one. Keeping every observed ID catches repeats across pages without accumulating history in JVM memory. The database stores one observation per event. Size retention accordingly.

In psql set `run_id` to the ID returned at creation.

```sql
\set run_id 'YOUR_RUN_UUID'
SELECT status, reason, run_revision, pages_processed, checked_count, matched_count,
       missing_count, conflict_count, target_checkpoint_revision, target_cursor = next_scan_cursor AS reached
FROM reconciliation_runs WHERE id = :'run_id';

SELECT page_no, checked_count, matched_count, missing_count, conflict_count
FROM reconciliation_scan_pages WHERE run_id = :'run_id' ORDER BY page_no;

SELECT page_no, external_event_id, outcome FROM reconciliation_run_events
WHERE run_id = :'run_id' ORDER BY page_no, external_event_id LIMIT 50;
```

**Interview exercise** — Suppose a direct ingestion inserts event 102 after the first step. Why does the completed run still show it missing? Each page observes a separate statement snapshot. A run assumes deterministic provider replay and records what was observed at comparison time. Any future recovery must recheck current state. The existing Day 24 repair remains restricted to its own one-page boundary.
