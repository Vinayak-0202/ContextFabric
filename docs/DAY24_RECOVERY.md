# Day 24 · Controlled missing-event recovery (M8b)

A successful sync can advance past an omitted change. A [preview](DAY23_RECONCILIATION.md) shows the gap. Repair lets an operator choose specific external IDs to recover from a fresh provider read. It never replaces conflicting receipts, edits customer rows or advances the live checkpoint.

## Run the lab

The fastest option uses the authenticated mock and a disposable PostgreSQL 17 database. Start Docker and run this command from the repository root.

```powershell
.\mvnw.cmd -Dtest=ReconciliationRepairTests test
```

To try the same flow manually, use a **fresh local lab database** and the [Day 21 Postman setup](DAY21_PROVIDER_ACCOUNTS.md) through folder B. Use a newly registered RetailCo source with no previous sync. Keep the app on loopback. Caller authentication, tenant membership checks and actor attribution are still pending.

In the Day 21 startup block, leave the worker enabled and set `$env:CONTEXTFABRIC_CONNECTOR_SCHEDULING_ENABLED = 'false'`. For the mock, replace the two `normal` mode arguments with `'omit-102-once','normal'`. Keep the customer page size at two. The first authenticated RetailCo customer request with `limit=2` and no cursor omits 102 but returns the usual first-page boundary. Later requests return normal history. Other accounts and order requests keep their usual behavior.

Use the following URL as the base for the requests in the table.

```text
{{providerBaseUrl}}/api/v1/tenants/{{retailTenantId}}/sources/{{retailSourceId}}/sync/customer-changes
```

| Step | POST request | Expected result |
| --- | --- | --- |
| 1 | Base URL, empty body, **once** | One receipt for 101 and checkpoint revision 1 |
| 2 | Append `/reconciliation/preview`, empty body | `COMPLETED`, two checked, one matched, 102 missing |
| 3 | Append `/reconciliation/repair`, JSON below | One insertion and a successful audit |
| 4 | Repeat the same repair | `ALREADY_PRESENT`, zero inserts, a new repair ID |
| 5 | Repeat the preview | Two matched, zero missing, revision still 1 |

Use the revision from the completed preview and select only IDs you intend to recover. Send `Content-Type: application/json`.

```json
{
  "expectedCheckpointRevision": 1,
  "externalEventIds": ["CRM-EVT-102"]
}
```

The first repair returns HTTP 200. The repair ID varies.

```json
{
  "repairId": "8a9b7c6d-1234-4567-8901-123456789012",
  "streamName": "customer-changes",
  "checkpointRevision": 1,
  "requested": 1,
  "inserted": 1,
  "alreadyPresent": 0,
  "results": [
    {"externalEventId": "CRM-EVT-102", "outcome": "REPAIRED"}
  ]
}
```

Repair accepts a positive integer revision and a nonempty list of unique, nonblank string IDs of up to 200 characters each. The configured page size bounds the selection, with a maximum of 100. Extra fields, including customer data, credentials and source versions, are rejected. The server refetches the provider's current record. The revision protects local sync progress. It does not pin the provider's historical payload or prove that the caller ran a preview.

## Verify the durable result

In psql, set the two values below to the actual IDs. The worker picks up each new receipt in `RECEIVED` status. Allow time for it to run before checking the customer.

```sql
\set tenant 'YOUR_TENANT_ID'
\set source 'YOUR_SOURCE_UUID'

SELECT revision, updated_at FROM connector_checkpoints
WHERE tenant_id = :'tenant' AND source_id = :'source' AND stream_name = 'customer-changes';

SELECT id, captured_revision, requested_event_ids, inserted_count,
       already_present_count, results, completed_at
FROM reconciliation_repairs
WHERE tenant_id = :'tenant' AND source_id = :'source' AND stream_name = 'customer-changes'
ORDER BY completed_at;

SELECT external_event_id, status FROM raw_events
WHERE tenant_id = :'tenant' AND source_id = :'source' ORDER BY external_event_id;

SELECT external_customer_id, source_version FROM customers
WHERE tenant_id = :'tenant' AND source_id = :'source' ORDER BY external_customer_id;
```

Expect two receipts and two successful repair records after the retry. The original receipt keeps its identity. A successful repair confirms durable ingestion. Projection can complete later or enter the normal worker retry lifecycle. A recovered version 1 cannot replace an existing version 5.

## Why the final lock matters

1. Before HTTP, validate the source, account, supported stream and expected revision. Reuse the preview fetcher to authenticate, spend quota and load the first page with no live cursor. Validate the whole page and require an exact cursor match and every selected ID.
2. In a separate Spring bean, start a short `READ_COMMITTED` transaction. Visit selected IDs in ascending string order so overlapping repairs acquire receipt identities consistently. `IngestionService` inserts each missing event. If a concurrent writer wins, the next statement can see its committed receipt and compare the type and JSON.
3. Lock the tenant, source and stream checkpoint with `SELECT ... FOR UPDATE` after the receipt writes. This matches the order used by sync. Compare the entire locked checkpoint with the captured value. Even an empty poll can change the revision while keeping the same cursor.
4. A mismatch or content conflict aborts the batch. Otherwise, insert the V11 audit and commit while still holding the checkpoint lock. If the audit insert fails, the receipt inserts roll back too. The separate quota transaction remains committed. Normal sync can advance as soon as the repair commits.

Day 23 uses Repeatable Read for a consistent comparison. Repair uses Read Committed because a losing insert needs to read the winner's newly committed receipt. In `ReconciliationRepairTests`, two tests use PostgreSQL's `pg_blocking_pids` to verify the losing transaction is actually waiting before the winner commits.

## Failure handling

| HTTP status | Action |
| --- | --- |
| 400 | Check stream, JSON types, ID count, uniqueness, length and extra fields. |
| 403 or 404 | Check the account grant and tenant/source ownership. |
| 409 | Rerun preview after a stale revision. Investigate changed boundaries or missing IDs. Preserve conflicting evidence and review the mapping before retrying. |
| 429 | Honor `Retry-After`. Normal sync, preview and repair share quota and cooldown. |
| 502, 503 or 504 | Investigate upstream validation, credentials, availability or timeout. Preview again before retrying. |

A second normal RetailCo sync usually advances beyond the first page. One-page repair then cannot establish a matching boundary. Leave the checkpoint intact. Multi-page recovery, request-level idempotency keys and durable history for failed attempts remain future work.

**Interview exercise** — Draw the sequence where two operators select the same IDs in opposite order and a normal sync advances during HTTP. Which constraint prevents duplicate receipts? Which check prevents a stale batch from committing? Why can two successful requests produce two audit records for one receipt?
