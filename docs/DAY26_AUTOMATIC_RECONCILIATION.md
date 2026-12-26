# Day 26 · Automatic reconciliation and durable workers (M8d)

An automatic run is a finite scan of the history up to the checkpoint captured at creation. Even when live sync continues, its target stays fixed. The same writer compares each page for both execution modes. Neither mode repairs receipts.

## Run the lab

1. Start with a fresh local database and follow the [Day 25 setup](DAY25_RECONCILIATION_RUNS.md#try-the-restart-lab) **only through registering the RetailCo source**. Use the `omit-102-once` mock and page size 2. Before launching Spring Boot set the following environment variable in the same PowerShell session. Keep connector scheduling and event processing disabled for the lab.

```powershell
$env:CONTEXTFABRIC_RECONCILIATION_SCHEDULING_ENABLED = 'true'
```

2. Import the [Day 26 Postman collection](../requests/day26-automatic-reconciliation.postman_collection.json). Set `providerBaseUrl`, `retailTenantId` and `retailSourceId`. Run it once with a **500 ms delay between requests**. The first two requests write real sync data and advance the live checkpoint to revision 2. The third queues the scan. The collection polls progress up to 60 times and then checks discrepancies. If sending individual requests, repeat the progress GET until completion.
3. Expect two pages, three events checked, two matches, one missing event (`CRM-EVT-102`) and zero conflicts. The completed scan has no lease or due time. The checkpoint remains at revision 2. No request to `/step` is necessary.

## API

Use the existing path for the MOCK_CRM customer stream.

```http
POST /api/v1/tenants/{tenantId}/sources/{sourceId}/sync/customer-changes/reconciliation/runs
Content-Type: application/json

{"executionMode":"AUTOMATIC"}
```

Creation returns **201** with the run ID, target checkpoint revision, counters, mode and zero consecutive failures. The request thread does no CRM I/O. A disabled scheduler leaves the row queued until an enabled instance polls the same database. A second active automatic run for the same tenant, source and stream returns **409**, as does a manual step on an automatic run. An empty body, `{}` or explicit `MANUAL` preserves the Day 25 contract and response shape.

- `GET /runs/{runId}` returns committed progress. For automatic runs, `nextAttemptAt` shows the due time while running. A past timestamp can mean the worker is already executing or no poller is available. The response omits the internal cursor and lease token. When present, `lastErrorCode` is a sanitized code.
- `GET /runs/{runId}/discrepancies?limit=50` uses the existing external ID keyset. Results remain provisional unless the run is `COMPLETED`. Start pagination again after completion.
- Source grants are checked on every fetch and read. If access is revoked, the worker records a permanent failure. An operator with database access can diagnose it while API reads remain denied.

## Crash and two-instance exercise

On the same lab data, set the following before restarting Spring Boot to give yourself more time to interrupt the next scan.

```powershell
$env:CONTEXTFABRIC_RECONCILIATION_SCHEDULING_CONTINUATIONDELAYMS = '15000'
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\start-local.ps1
```

Send only **Queue automatic scan** again. Once the progress GET shows one page, stop Spring Boot. Keep the standalone mock and PostgreSQL alive. Restart the app with scheduling enabled. Repeat the GET with the saved ID. Page two should commit automatically when due. If the process dies during a fetch, allow the previous lease to expire first.

For a second instance, start another PowerShell process from the same configured shell so both inherit matching disposable mock credentials. Use `-Port 8082` with `start-local.ps1` and connect to the same database. Both instances need the same account grants. Use the Day 21 Shop source to sync customer changes once. Queue one automatic scan per source and compare progress on both ports. Either process can claim either job. Both should agree on each run's counters. Keep this lab on loopback until inbound caller authorization is available.

In psql, inspect progress and check that the page count agrees with the committed rows.

```sql
\set run_id 'YOUR_RUN_UUID'
SELECT status, execution_mode, target_checkpoint_revision, run_revision,
       pages_processed, checked_count, matched_count, missing_count, conflict_count,
       next_attempt_at, lease_until, consecutive_failures, last_error_code, reason,
       (SELECT count(*) FROM reconciliation_scan_pages p WHERE p.run_id = r.id) AS saved_pages
FROM reconciliation_runs r WHERE r.id = :'run_id';

SELECT page_no, external_event_id, outcome FROM reconciliation_run_events
WHERE run_id = :'run_id' ORDER BY page_no, external_event_id LIMIT 50;
```

## Why the worker is safe to retry

1. A dedicated single-thread scheduler per enabled instance polls after a fixed delay. PostgreSQL orders due automatic runs by due time and ID. `FOR UPDATE SKIP LOCKED` lets another worker skip rows currently being claimed or finalized. A short transaction assigns one UUID lease and commits.
2. The worker validates the grant and spends a shared provider permit. No transaction or checked-out database connection spans the HTTP request. One claim fetches at most one page.
3. The writer locks the run and checks status, scope, mode, token, database time, revision and cursor. It repeats the checks when advancing progress. If the lease expired during a blocked insert, the last update affects zero rows and the whole transaction rolls back. The same fence protects invalid traversal and retry updates.
4. Success commits page, observations, counters, revision and lease release together. It resets failures and schedules a continuation only if more history is needed. Storage or process failure leaves an outstanding claim recoverable after expiry.

The checkpoint revision identifies the original target. The run revision identifies committed progress and terminal transitions. A lease token identifies the current owner even when two attempts share a revision. A crash can cause a duplicate HTTP fetch and another quota charge. It cannot give two workers permission to commit the same page.

## Retry and stopping rules

| Outcome | Durable effect |
| --- | --- |
| Account bucket empty or already cooling down | Release and defer until at least the eligible time, with a one-second minimum. Keep the current failure count. |
| Upstream HTTP 429 | Increment failures and wait for the later of the shared cooldown and local backoff. |
| 503, 504, timeout, malformed page or other CRM error | Increment failures. Delay 5, 10, 20 and 40 seconds. The default fifth consecutive failure ends the run as `FAILED` with `RETRY_EXHAUSTED`. The delay caps at 60 seconds for larger budgets. |
| Invalid grant, credential or upstream 401/403 | Fail immediately with the sanitized access code. Fix access before creating another run. |
| Repeated cursor, duplicate event, unreachable target or page budget | End as `INCONCLUSIVE` using the Day 25 traversal rules. |
| Expired or replaced lease | Discard the result. The stale worker cannot change the replacement owner's next attempt or failure count. |

Only a completed traversal reaches the captured target. Results still describe separate page snapshots. Any later recovery must recheck the current receipt.

## Configuration and tests

Defaults under `contextfabric.reconciliation.scheduling` are `enabled=false`, `poll-delay-ms=1000`, `lease-seconds=30`, `continuation-delay-ms=1000` and `max-failures=5`. Choose a lease longer than the provider timeout plus database and scheduling overhead. A short lease can repeatedly waste quota. A long one delays crash recovery. No worker sleeps for retry backoff.

```powershell
.\mvnw.cmd "-Dtest=ReconciliationRunTests,ReconciliationLeaseTests" test
.\mvnw.cmd verify
```

The tests use disposable PostgreSQL databases. They force a lease change at the same revision, expire a lease after observation insertion, hold the first candidate locked, simulate upstream errors and drain one account's bucket while another account continues.

**Interview exercise** — Worker A fetched page two but lost its lease. Worker B claims that same revision. Which predicate rejects A's delayed 503, and what would happen if the retry path checked only the revision?
