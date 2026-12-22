# Day 20 · Two REST streams on one source

> **V9 and later** — This historical lab used an unbound REST source. Follow the [Day 21 account setup](DAY21_PROVIDER_ACCOUNTS.md) and its Postman collection for the current app. The mock requires credentials and unbound sources return 409 on connector operations.

One source represents one external system. Each stream tracks progress through one dataset. Use [the Day 20 Postman collection](../requests/day20-multi-stream.postman_collection.json) with the synthetic Commerce source. Existing customer-only schedules and cursors continue to work without a migration.

## 1. Start the lab

Use Java 21 and Docker Desktop. Follow the [local setup](../README.md#build-and-run) for a new database. Use an isolated development database because all REST sources on this app share the same configured mock provider. Keep the default page size of two.

In one PowerShell terminal at the repository root, start the provider. Its two optional modes control customers and orders independently.

```powershell
java src/test/java/com/contextfabric/connector/MockCrmServer.java 9090 normal normal
```

In a second terminal, enable both the connector poller and the event worker. Both default to disabled.

```powershell
$env:CONTEXTFABRIC_CONNECTOR_SCHEDULING_ENABLED = 'true'
$env:CONTEXTFABRIC_PROCESSING_ENABLED = 'true'
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\start-local.ps1
```

## 2. Run the Postman folders

Import the collection and send requests in order. Its `multiBaseUrl` defaults to `http://localhost:8081`. Use a fresh tenant for each run.

1. **Folder A, requests 01–06** register one REST source, discover both streams and check that an unsupported stream returns 400. Request 05 pulls the order first. For a visible demonstration, wait until `ORD-501` appears in SQL before pulling the customers with 06. Each POST accepts one page. The worker applies the receipts asynchronously.
2. Open a third terminal with `docker compose exec postgres psql -U contextfabric -d contextfabric`. Use the collection's `multiTenantId` and `multiSourceId` in the two psql variables below. Wait until the query returns one row. Copy **source_customer_id** to the collection variable **multiCustomerId**. This is the internal customer UUID.
3. **Folder B, requests 07–10** create the canonical customer and verify that the original order appears without replay. Enable customers every 30 seconds and orders every 15 seconds. Newly enabled jobs are immediately due.
4. **Folder C, requests 11–13** run after both jobs report `lastSuccessAt` and all five receipts are `COMPLETED`. The worker should have applied customer version 2 and order version 2. Request 13 checks that the order is now `PAID` and kept its UUID.
5. **Folder D, requests 14–16** pause orders, check that customers remain enabled, then pause customers. An already leased page may finish. Manual sync remains available.

```sql
\set tenant 'paste-multiTenantId'
\set source 'paste-multiSourceId'

SELECT external_order_id, external_customer_id, status, source_version
FROM orders WHERE tenant_id = :'tenant' AND source_id = :'source';

SELECT id AS source_customer_id, external_customer_id, source_version
FROM customers WHERE tenant_id = :'tenant' AND source_id = :'source'
  AND external_customer_id = 'CUS-101';

SELECT external_event_id, status
FROM raw_events WHERE tenant_id = :'tenant' AND source_id = :'source'
ORDER BY external_event_id;

SELECT j.stream_name, j.enabled, j.interval_seconds, c.cursor_value, c.revision,
       j.next_run_at, j.last_success_at, j.consecutive_failures, j.last_error_code
FROM connector_sync_jobs j
LEFT JOIN connector_checkpoints c USING (tenant_id, source_id, stream_name)
WHERE j.tenant_id = :'tenant' AND j.source_id = :'source'
ORDER BY j.stream_name;
```

| Stream | After folder A | After first scheduled success | Interval |
| --- | --- | --- | --- |
| `customer-changes` | `cursor-002` | `cursor-003` | 30 s |
| `order-changes` | `order-cursor-001` | `order-cursor-002` | 15 s |

Each starts at revision 1 after folder A. Successful empty polls advance the revision while keeping the terminal cursor. The order fixture models a payment arriving on a later poll, so the first order page has `hasMore: false`.

## 3. Simulate an order outage

For a separate run, pause after request 08 and restart only the provider with the following command.

```powershell
java src/test/java/com/contextfabric/connector/MockCrmServer.java 9090 normal 503
```

Run 09 and 10. Check the SQL above. Customers progress to `cursor-003`. Orders stay at `order-cursor-001`, record `CRM_UNAVAILABLE` and retry with increasing delay. Restart the mock in `normal normal` mode. Leave the jobs enabled. After the order retry succeeds, check for zero consecutive failures and continue with folder C. Each mode accepts `normal`, `empty`, `503`, `429`, `slow` or `invalid-json`.

## API and design

All paths below follow `/api/v1/tenants/{tenantId}/sources/{sourceId}/sync`. A registered REST source is required. Unknown or cross-tenant sources return 404. WEBHOOK sources and unsupported streams return 400.

| Method and path | Purpose |
| --- | --- |
| `GET /streams` | Discover registered handlers |
| `POST /{streamName}` | Fetch one page with an empty request body |
| `PUT /{streamName}/schedule` | Configure polling with e.g. `{"enabled":true,"intervalSeconds":15}` |
| `GET /{streamName}/schedule` | Inspect enabled state, timing and retry history |

Spring discovers the handlers. The registry rejects duplicate names and supplies the scheduler's allowlist. Each handler selects a fixed upstream path and validates its page. The page writer persists receipts and advances the matching checkpoint in one transaction. Scheduled completion also verifies the lease and reschedules that same job. The event worker projects orders and customers. The context query matches tenant, source and external customer ID, so an order can arrive before its customer.

**Why do streams have separate cursors but share event IDs?** Each feed orders its own changes. Receipts use the existing key `(tenant_id, source_id, external_event_id)`, so provider change IDs must be unique across streams on one source. The fixture uses `CRM-EVT-*` and `ORDER-EVT-*`. An identical replay counts as a duplicate. Conflicting content rolls back the page and returns 409 for manual sync. A scheduled conflict pauses that stream. Real accounts with stream-local IDs need an explicit identity strategy before integration.
