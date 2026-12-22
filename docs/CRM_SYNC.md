# CRM synchronization

> **V9 and later** — This historical lab used an unbound REST source. Follow the [Day 21 account setup](DAY21_PROVIDER_ACCOUNTS.md) and its Postman collection for the current app. The mock requires credentials and unbound sources return 409 on connector operations.

A manual sync fetches one page from a standalone synthetic CRM. Each registered REST source uses the same configured mock feed. Each tenant, source and stream has its own checkpoint. Use a fresh REST source for the lab. To run on a timer, follow [automatic synchronization](#automatic-synchronization).

For customer and order changes on one source, use the [Day 20 multi-stream lab](DAY20_MULTI_STREAM.md). The customer-only steps below still work with the same URLs and checkpoints.

## Start the two processes

Start Docker Desktop. In one PowerShell terminal at the repository root, launch the mock with Java 21.

```powershell
java src/test/java/com/contextfabric/connector/MockCrmServer.java 9090 normal
```

In a second terminal, enable the existing event worker and start ContextFabric. Manual sync runs independently of this worker.

```powershell
$env:CONTEXTFABRIC_PROCESSING_ENABLED = 'true'
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\start-local.ps1
```

The mock serves `GET http://127.0.0.1:9090/mock-crm/customer-changes?limit=2`. The connector adds the provider's opaque cursor to later requests. Its settings in `application.properties` are `contextfabric.crm.base-url`, `page-size` (1–100), `connect-timeout` and `request-timeout` under the same prefix. The defaults use two changes per page, a two-second connection timeout and a five-second request deadline.

## Run the lab

Import [Incremental CRM sync](../requests/crm-sync.postman_collection.json) in Postman. Send the requests in order. Each sync is a POST with an empty body.

```http
POST {{baseUrl}}/api/v1/tenants/{{tenantId}}/sources/{{sourceId}}/sync/customer-changes
```

1. Register the tenant and REST source with requests 1 and 2. Request 3 pulls two customer creations and commits their receipts.
2. Open `docker compose exec postgres psql -U contextfabric -d contextfabric` and substitute the Postman tenant and source IDs in the queries below. Wait for the worker to project `CUS-101`. Copy its `customers.id` into the collection variable `sourceCustomerId`.
3. Requests 4 and 5 create the canonical customer and capture the original link time. To reproduce restart recovery, stop and restart ContextFabric with the same PostgreSQL volume. Keep the mock running and reuse the saved variables.
4. Request 6 pulls the update. Repeat the context GET in request 7 until `CUS-101` reaches version 2 with `alex.new@example.com`. The test checks that the customer UUID and link time stayed the same.
5. Request 8 polls the terminal cursor. Inspect the checkpoint and receipts again.

```sql
SELECT stream_name, cursor_value, revision, updated_at
FROM connector_checkpoints
WHERE tenant_id = '<tenantId>' AND source_id = '<sourceId>'
  AND stream_name = 'customer-changes';

SELECT id, external_event_id, status, attempt_count
FROM raw_events
WHERE tenant_id = '<tenantId>' AND source_id = '<sourceId>'
ORDER BY external_event_id;

SELECT id, external_customer_id, source_version, last_event_id
FROM customers
WHERE tenant_id = '<tenantId>' AND source_id = '<sourceId>'
ORDER BY external_customer_id;
```

| Sync | Fetched | Inserted | Duplicates | hasMore | Cursor | Revision |
| --- | ---: | ---: | ---: | --- | --- | ---: |
| First | 2 | 2 | 0 | true | cursor-002 | 1 |
| Second | 1 | 1 | 0 | false | cursor-003 | 2 |
| Empty poll | 0 | 0 | 0 | false | cursor-003 | 3 |

## Why the transaction boundary matters

`ConnectorSyncService` validates the source and initializes the checkpoint at revision zero. The HTTP call and the adapter's validation run outside the page transaction. The adapter checks the event envelope explicitly because internal service calls bypass MVC validation. It uses the customer normalizer to check full snapshots and retains the provider change ID for deduplication.

Calling the separate Spring bean `SyncPageWriter` starts a Read Committed transaction. Each `IngestionService.ingest` call joins it. The final update checks the revision read before the HTTP call. A stale revision or conflicting change ID throws and rolls back the entire page. Every accepted page increments the revision, including an empty poll with an unchanged cursor.

The checkpoint records durable acceptance. Projection happens later when the worker claims the raw events. A completed sync can therefore return while customer data is still at the previous version. If a sync response is lost after commit, the next manual POST starts at the saved cursor. A repeated provider change ID with identical content counts as a duplicate.

## Failure exercises

Stop the mock and relaunch it with another mode in place of `normal`. Send just the sync POST again, then check the SQL above. The first failed fetch can leave an initialized checkpoint at revision zero. Subsequent failed pages preserve the last committed cursor and revision. The collection's success assertions target the normal fixture.

| Mode or condition | Result |
| --- | --- |
| `empty` | 200 with zero changes at the current position |
| `429` | 429 rate limit |
| `503` | 503 upstream unavailable |
| `slow` | 504 after the configured deadline with default timeouts |
| `invalid-json`, invalid envelope, or connection failure | 502 |
| Webhook source | 400 |
| Unknown source or wrong tenant | 404 |
| Change ID conflict or stale checkpoint | 409 with details |

The connector makes one fetch per manual invocation. Restore the mock to normal mode before trying again. To run the connector integration tests, use `.\mvnw.cmd "-Dtest=ConnectorSyncTests" test`.

## Automatic synchronization

Flyway V8 stores the next due time and lease in `connector_sync_jobs`. The existing `connector_checkpoints` row records how far the stream has progressed. The manual POST remains available for every registered REST source, even without a schedule.

Use the mock server from the startup steps above. Start the application with these settings in the second PowerShell terminal. The connector poller defaults to disabled. The event worker controls projection separately.

```powershell
$env:CONTEXTFABRIC_CONNECTOR_SCHEDULING_ENABLED = 'true'
$env:CONTEXTFABRIC_PROCESSING_ENABLED = 'true'
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\start-local.ps1
```

1. Use the CRM collection to register a fresh tenant and REST source. For this exercise, stop before the first manual sync.
2. In that collection, send the PUT below with a raw JSON body. The response includes the persisted schedule. New and re-enabled jobs are eligible on the next tick.
3. Send GET on the same URL. With two items per page, the first page advances to `cursor-002`. The next tick after the one-second continuation delay fetches the update at `cursor-003`. Later empty polls keep that cursor and advance the revision.
4. Repeat PUT with `enabled` set to false to pause. A current owner may finish. Repeating the same settings preserves the due time. An interval change applies after the next successful page, preserving any pending retry.

```http
PUT {{baseUrl}}/api/v1/tenants/{{tenantId}}/sources/{{sourceId}}/sync/customer-changes/schedule
Content-Type: application/json

{"enabled":true,"intervalSeconds":30}
```

```http
GET {{baseUrl}}/api/v1/tenants/{{tenantId}}/sources/{{sourceId}}/sync/customer-changes/schedule
```

Both operations return 200 with the schedule. GET returns 404 before configuration. Unknown or cross-tenant sources return 404. WEBHOOK sources and invalid intervals return 400. Use an integer between 5 and 3600 seconds. Each REST source has its own schedule and checkpoint. The lab uses the same configured mock CRM endpoint for all of them.

### Observe recovery

Restart only the mock with `java src/test/java/com/contextfabric/connector/MockCrmServer.java 9090 503`. After the next due tick, check the schedule and checkpoint in PostgreSQL. Replace the placeholders with the tenant and source IDs.

```sql
SELECT j.enabled, j.next_run_at, j.lease_until, j.consecutive_failures,
       j.last_error_code, j.last_success_at, c.cursor_value, c.revision
FROM connector_sync_jobs j
LEFT JOIN connector_checkpoints c USING (tenant_id, source_id, stream_name)
WHERE j.tenant_id = '<tenantId>' AND j.source_id = '<sourceId>'
  AND j.stream_name = 'customer-changes';
```

Transient failures delay the next attempt by 5, 10, 20, 40 and then 60 seconds. A 429 uses Retry-After in seconds or an HTTP date, with a 60-second fallback. Restore the mock to `normal` and restart the app with scheduling enabled. The next successful page clears the failure count and error. A stale revision retries after one second without counting a provider failure. An event ID conflict pauses that source. Investigate the conflicting payload before re-enabling it.

### Coordination across instances

Each instance polls every 1000 ms by default, configurable via `contextfabric.connector.scheduling.poll-delay-ms`. Each tick claims at most one due job in PostgreSQL. The claim commits before HTTP. After 30 seconds another worker may reclaim abandoned work. The completion transaction locks the row, checks the lease, writes the page and checks ownership again while setting the next run. A failed final check rolls back both receipts and checkpoint. The lease protects writes even if two HTTP calls overlap after expiration.
