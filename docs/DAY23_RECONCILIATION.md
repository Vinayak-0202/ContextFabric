# Day 23 · Reconciliation preview (M8a)

Suppose RetailCo's CRM returns event 101 and advances past event 102. The page writer can commit everything it received and the next poll can still miss 102. A checkpoint records progress. To check completeness, replay history independently and look for each expected receipt.

## Try it locally

Use a connected MOCK_CRM REST source from [Day 21](DAY21_PROVIDER_ACCOUNTS.md). For a fresh RetailCo setup, stop after folder B. Keep scheduling paused and use the default page size of two. In the Day 21 Postman collection, run the RetailCo customer sync once. Duplicate that request and append `/reconciliation/preview` to its URL. Both requests take an empty body.

```http
POST {{providerBaseUrl}}/api/v1/tenants/{{retailTenantId}}/sources/{{retailSourceId}}/sync/customer-changes

POST {{providerBaseUrl}}/api/v1/tenants/{{retailTenantId}}/sources/{{retailSourceId}}/sync/customer-changes/reconciliation/preview
```

Expect two matches for a normal first page. If the source already has a checkpoint, start with the preview. After RetailCo has synced the second page, expect `INCONCLUSIVE`. Leave the checkpoint in place.

## Reproduce a missed event

With Docker running, execute the focused tests from PowerShell. They use a disposable PostgreSQL database and an authenticated mock HTTP server.

```powershell
.\mvnw.cmd '-Dtest=ConnectorSyncTests$ReconciliationPreview,ReconciliationReaderTests' test
```

In `detectsMissedChangeWithoutRepairingReceiptsCustomersOrCheckpoint`, the provider initially omits 102. Sync stores 101 and the worker projects its customer. The provider then returns both events with the same page boundary. Each of two previews must produce this response and leave the checkpoint, original receipt and customer unchanged.

```json
{
  "streamName": "customer-changes",
  "status": "COMPLETED",
  "mode": "PREVIEW",
  "checkpointRevision": 1,
  "checked": 2,
  "matched": 1,
  "missing": 1,
  "conflicts": 0,
  "discrepancies": [
    {"externalEventId": "CRM-EVT-102", "type": "MISSING"}
  ]
}
```

## Interpret the result

| HTTP response | Meaning | Operator action |
| --- | --- | --- |
| 200 `COMPLETED` | The checkpoint stayed stable through the reread and the historical page ended at its exact cursor. | Review missing IDs and conflicts. Zero discrepancies covers only the returned page. |
| 200 `INCONCLUSIVE` | The page ended at a different cursor. | Check page size and sync progress. Comparing multiple pages requires a future bounded scan. |
| 200 `STALE_PREVIEW` | The checkpoint changed or disappeared between capture and the database snapshot. | Retry after sync settles. |
| 409 | The stream has no checkpoint or the source lacks a connection. | Check the binding and perform the initial normal sync. |
| 400 or 404 | Unsupported stream or source type, or the source is unavailable under this tenant. | Check the tenant, source and stream. Only customer changes support preview. |
| 429 | Local quota is exhausted or the provider throttled the account. | Honor `Retry-After`. The [shared cooldown](DAY22_PROVIDER_QUOTAS.md) also applies to normal sync. |
| 502 | The provider response was invalid, contained duplicate IDs, or another upstream error occurred. | Investigate the provider response before relying on any counts. |

Read `status` first. Both skipped states return the captured revision with zero counts and an empty discrepancy list. A first sync that failed after initializing a checkpoint can leave revision zero with a null cursor. A valid CRM page cannot match that boundary.

## How the comparison works

1. `ReconciliationService` checks the source, account grant and stream, then reads the existing checkpoint. The registered handler fetches once with a null cursor, even if the provider reports more pages. It reuses sync's authentication, rate limiter and validation. A map keyed by event ID rejects duplicate provider IDs.
2. `ReconciliationReader` starts a short read-only transaction after HTTP. It rereads the checkpoint, checks the revision and compares the opaque cursor by exact equality. An empty poll can advance the revision without changing the cursor.
3. One query loads matching receipts using tenant, source and external IDs. An empty page skips the query. The existing unique index covers that identity. An in-memory map gives average linear work and space in the page size, plus the cost of comparing payloads.
4. `ReconciliationComparator` visits changes in provider order. An absent receipt is `MISSING`. For an existing ID, ingestion's `EventContentComparator` requires the same event type and equivalent JSON. Numbers such as `1` and `1.0` compare equally. Different content is a `CONFLICT`. Processing status and customer projections do not participate.

### Two different races

| When another sync commits | What the preview sees |
| --- | --- |
| During provider HTTP, before the checkpoint reread | The newer revision is visible. The reader returns `STALE_PREVIEW` without comparing receipts. |
| After the checkpoint reread, before the receipt query | Both reads use the earlier snapshot. The report describes that revision. A later preview can see the new receipt. |

PostgreSQL's multiversion concurrency control (MVCC) lets readers see a consistent set of committed row versions. Under Read Committed, two queries can observe different commits. Repeatable Read keeps the checkpoint and receipts in one snapshot. [PostgreSQL 17 transaction isolation](https://www.postgresql.org/docs/17/transaction-iso.html)

For the second race, set a breakpoint inside the batch lookup callback in `ReconciliationReaderTests`. The test lets a second connection commit event E2 before the query executes. Predict which preview reports E2 as missing, then run the test.

## Recovery boundary

Keep the original receipt when a provider changes its contents. Investigate provider history and mapping versions before choosing a correction. A preview consumes quota but never ingests, advances the checkpoint, repairs projections or persists a run. It cannot detect a provider omission repeated on replay, local-only events, or failed downstream processing.

**Interview question** — Why do we need both a revision check and Repeatable Read? Describe the inconsistent result each prevents, and explain why holding a database row lock across the provider request would slow normal synchronization.
