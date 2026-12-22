# Day 19 · Test durable CRM scheduling

> **V9 and later** — This historical lab used an unbound REST source. Follow the [Day 21 account setup](DAY21_PROVIDER_ACCOUNTS.md) and its Postman collection for the current app. The mock requires credentials and unbound sources return 409 on connector operations.

[Import the Postman collection](../requests/day19-scheduler.postman_collection.json) and follow the eight folders in order. The 38 requests cover setup, schedule management, automatic pulls, identity continuity and provider recovery. Use the PostgreSQL checks alongside Postman to see cursor progress. The [Testcontainers checks](#9-run-the-concurrency-and-regression-tests) exercise overlapping transactions, expired leases and rollback.

## 1. Start the local lab

Use JDK 21, Docker Desktop and the repository root in each PowerShell terminal. Follow the [local setup](../README.md#build-and-run) for a new PostgreSQL volume. Use an isolated development database. The mock feed and its failure mode are shared by every enabled REST source using this application.

**Terminal A** runs the Java CRM fixture. Keep the default page size of two and request timeout of five seconds.

```powershell
java src/test/java/com/contextfabric/connector/MockCrmServer.java 9090 normal
```

**Terminal B** runs ContextFabric. Stop any earlier instance on port 8081 first. Both background tasks default to disabled. The first flag enables pulling and the second enables customer projection.

```powershell
$env:CONTEXTFABRIC_CONNECTOR_SCHEDULING_ENABLED = 'true'
$env:CONTEXTFABRIC_PROCESSING_ENABLED = 'true'
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\start-local.ps1
```

**Terminal C** opens a SQL session. Keep it open across the application restart.

```powershell
docker compose exec postgres psql -U contextfabric -d contextfabric
```

In Postman Desktop, choose **Import** and select `requests/day19-scheduler.postman_collection.json`. Open **ContextFabric | Day 19 durable CRM schedules**. Select **No environment**. The collection uses `labBaseUrl = http://127.0.0.1:8081`. The requests are unsigned and use the local REST connector.

Use **Send** on each numbered request and read **Test Results**. Pause at the indicated steps to change the mock, copy one customer UUID and restart the app. Running the entire collection in one pass skips those steps. If a scheduled GET returns 200 while a state assertion fails, wait for the expected transition and repeat that GET.

## 2. Register the sources and validate schedule management

Send **01–06** in folder A once. Each registration generates a new UUID. Request 02 resets the saved variables for a fresh run. Use the collection's **Variables** tab to find them.

| Request | Method and path | Expected result |
| --- | --- | --- |
| 01 | GET `/actuator/health` | 200 and `UP` |
| 02–03 | POST `/api/v1/tenants` | 201 for each. Saves `labTenantId` and `labOtherTenantId`. |
| 04–06 | POST `/api/v1/tenants/{{labTenantId}}/sources` | 201 for Primary CRM, Support and Secondary CRM. Saves `labSourceId`, `labWebhookId` and `labLinkSourceId`. |

### Schedule API

PUT creates or updates a schedule. GET on the same URL reads it. The booleans and integers in the request must be native JSON values. The valid interval is 5–3600 seconds inclusive.

```http
PUT {{labBaseUrl}}/api/v1/tenants/{{labTenantId}}/sources/{{labSourceId}}/sync/customer-changes/schedule
Content-Type: application/json

{
  "enabled": true,
  "intervalSeconds": 30
}
```

```http
GET {{labBaseUrl}}/api/v1/tenants/{{labTenantId}}/sources/{{labSourceId}}/sync/customer-changes/schedule
```

A successful response includes `tenantId`, `sourceId`, `streamName`, `enabled`, `intervalSeconds`, `nextRunAt`, `lastSuccessAt`, `consecutiveFailures` and `lastErrorCode`. The lease token stays internal. A 200 on PUT confirms the configuration was saved. A later `lastSuccessAt` confirms a committed page, including an empty one.

Send **07–16** in folder B. These checks use a paused schedule so background work cannot move its deadline during the comparison.

| Request | Test | Expected HTTP |
| --- | --- | --- |
| 07 | GET before registration of a schedule | 404 |
| 08 | PUT using a nonexistent source UUID | 404 |
| 09 | PUT for the primary source under the other tenant | 404 |
| 10 | PUT for the Support WEBHOOK source | 400 |
| 11–12 | PUT with intervals 4 and 3601 | 400 |
| 13–15 | PUT with `enabled: false` twice, then GET | 200 each. Same `nextRunAt`, zero failures, no successful poll yet. |
| 16 | GET under the other tenant after creation | 404 |

### SQL A — observe the primary job

In terminal C, replace the two values with the UUIDs from 02 and 04. Run this block once per psql session. Use `EXECUTE day19;` each time the walkthrough asks for SQL A. Reopening psql requires running this block again.

```sql
\set tenant 'paste-labTenantId'
\set primary_source 'paste-labSourceId'
\x auto
PREPARE day19 AS
SELECT j.enabled, j.interval_seconds, j.next_run_at, j.lease_until,
       j.last_success_at, j.consecutive_failures, j.last_error_code,
       EXTRACT(EPOCH FROM (j.next_run_at - j.updated_at))::int AS delay_seconds,
       c.cursor_value, c.revision,
       (SELECT count(*) FROM raw_events r
        WHERE r.tenant_id = j.tenant_id AND r.source_id = j.source_id) AS receipts
FROM connector_sync_jobs j
LEFT JOIN connector_checkpoints c USING (tenant_id, source_id, stream_name)
WHERE j.tenant_id = :'tenant'
  AND j.source_id = :'primary_source'::uuid
  AND j.stream_name = 'customer-changes';
EXECUTE day19;
```

Expect one disabled row and zero receipts after 16. Read `delay_seconds` immediately after a successful or failed attempt, before a claim or configuration change updates `updated_at`. It measures the assigned delay, independent of how long you took to inspect it.

## 3. Watch the automatic pages and empty poll

In terminal C, enter `EXECUTE day19` followed on a new line by `\watch 0.5` to sample the job every half second. Press Ctrl+C to finish watching. The first page is visible briefly. The integration test also checks it deterministically.

1. Send **17** in folder C. It enables Primary CRM. The next scheduler tick claims it. Every page on this source is fetched automatically.
2. Repeat **18** until the last successful page sets a 30-second interval. Confirm three receipts in SQL A.
3. Wait at least 30 seconds after the latest success. Repeat **19** until `lastSuccessAt` advances. Compare the revision, cursor and receipt count with step 2.

| Committed page | Cursor | Revision | Receipts | Assigned delay |
| --- | --- | ---: | ---: | ---: |
| Two customer creations | `cursor-002` | 1 | 2 | 1 second |
| CUS-101 update | `cursor-003` | 2 | 3 | 30 seconds |
| First empty page | `cursor-003` | 3 | 3 | 30 seconds |

Each subsequent successful empty poll increments the revision. A higher revision is normal if you waited longer. The cursor and receipt count stay fixed.

## 4. Verify the identity mapping across an update

Folder D uses Secondary CRM to give you time to link version 1. Its first page is seeded manually. The scheduler fetches version 2. This also checks that both paths share a checkpoint.

1. Send **20 exactly once**. The manual POST to `/api/v1/tenants/{{labTenantId}}/sources/{{labLinkSourceId}}/sync/customer-changes` returns revision 1 with two inserted events. A second POST advances the cursor.
2. Run **SQL B** in terminal C. Replace the source variable with the UUID from 06. Repeat the SELECT while the worker projects CUS-101.

```sql
\set secondary_source 'paste-labLinkSourceId'
SELECT id, external_customer_id, source_version, last_event_id
FROM customers
WHERE tenant_id = :'tenant' AND source_id = :'secondary_source'::uuid
  AND external_customer_id = 'CUS-101';
```

3. Save the **id** column at version 1 as the collection variable `labCustomerId`. This is the one manual ID transfer. The customer lookup API requires the projection UUID.
4. Run the following requests in order.

| Request | Action | Expected result |
| --- | --- | --- |
| 21 | GET `/sources/{{labLinkSourceId}}/customers/{{labCustomerId}}` under the lab tenant | 200 and CUS-101 at version 1 |
| 22 | POST `/canonical-customers` under the lab tenant | 201 and saved `labCanonicalId` |
| 23 | GET `/canonical-customers/{{labCanonicalId}}/context` | Saves the original `linkedAt` and `lastEventId`. |
| 24 | PUT Secondary CRM schedule | 200 with interval 60. First scheduled pull starts at `cursor-002`. |
| 25 | Repeat the context GET until version 2 appears | Same source customer UUID and link time, new event UUID and `alex.new@example.com`. |
| 26–27 | PUT both schedules with `enabled` set to false | 200 each. Wait for active leases to clear. |

Run SQL A and record the primary cursor, revision, receipt count and last success. A disabled schedule allows an existing owner to finish. Take your baseline once `lease_until` is null.

## 5. Simulate HTTP 503 and measure durable backoff

1. In terminal A press Ctrl+C. Start the same mock on the same port with the following command. Leave terminal B running.

   ```powershell
   java src/test/java/com/contextfabric/connector/MockCrmServer.java 9090 503
   ```

2. Send **28** in folder E to enable Primary CRM. Repeat **29** until the schedule shows `CRM_UNAVAILABLE`. The GET itself returns 200 because it reads the stored schedule. The provider's status is reflected in `lastErrorCode`.
3. Run `EXECUTE day19;` in terminal C after each failure. Check `consecutive_failures` and `delay_seconds` against the table. The cursor, revision, receipt count and `last_success_at` must match the baseline from 27. Repeat 29 before the restart to capture the latest retry deadline.

| Consecutive failures | 1 | 2 | 3 | 4 | 5 and later |
| --- | ---: | ---: | ---: | ---: | ---: |
| Delay in seconds | 5 | 10 | 20 | 40 | 60 |

The PostgreSQL integration test advances eligibility directly and checks all six attempts, so observing one or two manually is enough.

## 6. Restart and resume

1. Stop ContextFabric in B with Ctrl+C while the failure is recorded. Keep PostgreSQL running. SQL A should still show the same job, failure history and checkpoint.
2. Stop the 503 fixture in A and start `java src/test/java/com/contextfabric/connector/MockCrmServer.java 9090 normal`.
3. Restart B with the same flags from step 1 and the same database. Go straight to **30** in folder F. Re-registering or re-enabling would change the experiment.
4. Repeat 30 after the stored deadline. Verify a newer success at or after the retry time, zero failures and a null error. SQL A should show a higher revision and the same three receipts. With this feed, recovery fetches an empty page at `cursor-003`.
5. Send **31** to pause. Record the new SQL A baseline after the lease clears.

## 7. Simulate a timeout

Restart A with `java src/test/java/com/contextfabric/connector/MockCrmServer.java 9090 slow`. The fixture takes ten seconds to respond and the client has a five-second deadline.

Send **32** in folder G. Wait for the deadline, then repeat **33** until it shows `CRM_TIMEOUT`. SQL A should show a first delay of five seconds. Confirm the cursor, revision, receipts and last success match the baseline after 31. Send **34** to pause and wait for `lease_until` to clear.

## 8. Simulate rate limiting and finish

Restart A with `java src/test/java/com/contextfabric/connector/MockCrmServer.java 9090 429`. Send **35** in folder H and repeat **36** until it shows `CRM_RATE_LIMITED`. Run SQL A **before 37**. The mock omits the Retry-After header, so the delay is 60 seconds. Check the checkpoint again. The automated test also covers a malformed header and a valid 123-second hint.

Send **37–38** to disable Primary CRM and read it back. In terminal C confirm that each source has one disabled job. Restore A to `normal` or stop the mock.

```sql
SELECT source_id, stream_name, enabled, count(*) AS jobs
FROM connector_sync_jobs
WHERE tenant_id = :'tenant'
GROUP BY source_id, stream_name, enabled;
```

Expect two rows for the two REST sources, both with `enabled = false` and `jobs = 1`. Support has no schedule.

## 9. Run the concurrency and regression tests

Use another PowerShell terminal at the repository root with Docker Desktop running. The test suite uses PostgreSQL 17 through [PostgresTestConfiguration](../src/test/java/com/contextfabric/PostgresTestConfiguration.java). Its database is separate from the lab. Keep automatic polling disabled in the test process so controlled claims come only from the tests.

```powershell
Remove-Item Env:CONTEXTFABRIC_CONNECTOR_SCHEDULING_ENABLED -ErrorAction SilentlyContinue
Remove-Item Env:CONTEXTFABRIC_PROCESSING_ENABLED -ErrorAction SilentlyContinue
.\mvnw.cmd "-Dtest=ConnectorSyncTests,WebhookApiTests,WebhookSignatureVerifierTests" test
.\mvnw.cmd verify
```

The focused selection covers 26 CRM and scheduling cases, 18 webhook API cases and one independent signature vector. The full run writes reports to `target/surefire-reports`. Record the final Maven totals in the project journal. See [connector tests](../src/test/java/com/contextfabric/connector/ConnectorSyncTests.java), [webhook API tests](../src/test/java/com/contextfabric/connector/webhook/WebhookApiTests.java) and [HMAC vector](../src/test/java/com/contextfabric/connector/webhook/WebhookSignatureVerifierTests.java).

### Why these cases need PostgreSQL

| Test method | What it proves |
| --- | --- |
| `concurrentClaimsProduceOneOwnerAndReclaimFencesLateSuccessAndFailure` | Two threads compete for one row. One claim wins. The test sets the lease into the past, reclaims with a fresh token, rejects the old owner's success and failure, and commits as the new owner. |
| `skipsLockedJobAndClaimsAnotherDueSource` | One transaction locks the oldest job. Another connection claims the next eligible source without waiting. |
| `expirationAfterCheckpointWriteRollsBackTheEntireCompletionTransaction` | A test-only PostgreSQL trigger expires the lease after the checkpoint update. The final check fails and the receipt, checkpoint, schedule and original token roll back together. |
| `manualSyncWinsDuringHttpAndScheduledWriterRetriesWithoutCountingAnOutage` | A latch holds the scheduled response while manual sync wins. Another connection can lock the job during HTTP. Only the manual receipt survives. The loser retries after one second with zero provider failures. |
| `conflictRollsBackReceiptsAndPausesOnlyTheAffectedSource` | A conflicting ID in a page rolls back the preceding insert, pauses its job, and allows another source to run. |

The lease tests use a timestamp change like the following **inside the test container**. The tests execute it for you. Keep it out of the manual lab database.

```sql
UPDATE connector_sync_jobs
SET lease_until = now() - interval '1 second'
WHERE source_id = ?;
```

This exercises real row locks, transaction rollback and conditional writes without a 30-second sleep. A pair of manual HTTP calls cannot force a particular order of row locks.

## 10. Day 19 acceptance record

| # | Check | Evidence to inspect |
| ---: | --- | --- |
| 1 | Configure and retrieve | 13–15, 17–18 |
| 2 | Unknown and cross-tenant sources | 08, 09, 16 |
| 3 | WEBHOOK and invalid intervals | 10–12 |
| 4 | Disable and prevent duplicate rows | 13–15, 26–27, 37–38 and final count |
| 5 | Automatic initial page | 17 and SQL A at revision 1 |
| 6 | Automatic incremental page | 18 and SQL A at revision 2 |
| 7 | Empty page follows normal interval | 19 and SQL A at revision 3 or later |
| 8 | Updated customer, stable mapping | 20–25 and SQL B |
| 9 | Persistent 503 backoff | 28–29 and `persistsCappedBackoffAndResetsItAfterRecovery` |
| 10 | Timeout and 429 | 32–36 and `honorsRateLimitAndTimeoutWithoutSavingAPage` |
| 11 | Failures preserve checkpoint | SQL A before and after 29, 33 and 36 |
| 12 | Restart resumes stored schedule | 29–30 with application restart |
| 13 | Successful retry clears failure count | 30 |
| 14 | Single owner under contention | Concurrent claim test in section 9 |
| 15 | Expired job reclaimed | Same test, new token |
| 16 | Late completion rejected | Same test, old token rejected |
| 17 | Entire completion rolls back | PostgreSQL trigger test in section 9 |
| 18 | Manual and scheduled sync race | Latch test in section 9 |
| 19 | Signed webhook regression | `WebhookApiTests` |
| 20 | Scheduler disabled by default | `managesOneScheduleWithoutExposingOrResettingItsLease` checks the absence of the scheduler bean |
| 21 | Independent known-answer test | `WebhookSignatureVerifierTests` verifies a precomputed HMAC and rejects an extra newline |
| 22 | Full Maven verification | [Project journal](PROJECT_JOURNAL.md) and Surefire reports |

### Troubleshooting

- **200 with no progress** — Check both the global connector flag in terminal B and `enabled` on the job. Check the due time, the current lease and whether the mock is listening on port 9090.
- **Receipts exist but CUS-101 is missing** — Check the processing flag, wait for projection and use the secondary source UUID in SQL B.
- **404 on 21** — Use the secondary customer's internal `customers.id`. Check that the two tenants and two REST sources were captured in the same run.
- **A failure GET returns the previous error code** — Wait for the new attempt to finish. Disabling and re-enabling preserve the failure history until a successful fetch.
- **Unexpected revision or email** — Check that the mock was in normal mode, its page size was two, and 20 ran only once. For a fresh run, pause the existing sources before restarting at 01.
