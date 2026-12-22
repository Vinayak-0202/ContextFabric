# Day 21 · Provider accounts and credentials

A REST source can bind to one approved MOCK_CRM account at registration. RetailCo can pull customers and orders. ShopCo can pull customers only. The two accounts both use customer ID `CUS-101` and event ID `CRM-EVT-101`. Each source owns its own receipts, customers, checkpoints and jobs.

## 1. Upgrade and create tenants

Stop all pre-V9 ContextFabric processes **before starting the upgraded app**. Flyway V9 creates `source_connections`, pauses old jobs and clears their leases. Existing receipts, identities and cursors stay in place. Previously registered sources remain available for manual event ingestion. Register fresh connected sources to poll the provider.

Use a development database and Java 21. Start Docker Desktop and run from the repository root.

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\start-local.ps1
```

Import the [Day 21 Postman collection](../requests/day21-provider-accounts.postman_collection.json). Use the default port 8081 or adjust `providerBaseUrl`. Send folder A **once**. Copy the returned tenant IDs from `retailTenantId` and `shopTenantId`. Stop the app with Ctrl+C.

## 2. Grant access locally

If you already have a private file, edit it in place. Otherwise copy the template.

```powershell
Copy-Item -LiteralPath .\provider-accounts.example.properties -Destination .\.env.providers
```

Replace both placeholders in `.env.providers` with the tenant IDs from folder A. Keep the two tenant IDs distinct. This Git-ignored file contains trusted grants and references. The application reads it at startup. Missing configuration grants no access.

| Account | Credential reference | Process environment variable | Authorized streams |
| --- | --- | --- | --- |
| `retail-001` | `mock-retail-token` | `CF_PROVIDER_TOKEN_MOCK_RETAIL_TOKEN` | customers and orders |
| `shop-002` | `mock-shop-token` | `CF_PROVIDER_TOKEN_MOCK_SHOP_TOKEN` | customers |

Use the following PowerShell block in one terminal. It generates two disposable tokens in memory so the mock and the app inherit matching credentials. No token is needed in Postman. Keep ports 9090 and 8081 free before starting.

```powershell
$env:CF_PROVIDER_TOKEN_MOCK_RETAIL_TOKEN = [guid]::NewGuid().ToString('N')
$env:CF_PROVIDER_TOKEN_MOCK_SHOP_TOKEN = [guid]::NewGuid().ToString('N')
$env:CONTEXTFABRIC_CONNECTOR_SCHEDULING_ENABLED = 'true'
$env:CONTEXTFABRIC_PROCESSING_ENABLED = 'true'
$mock = Start-Process -FilePath java -ArgumentList 'src/test/java/com/contextfabric/connector/MockCrmServer.java','9090','normal','normal' -WindowStyle Hidden -PassThru
try {
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\start-local.ps1
} finally {
    if (-not $mock.HasExited) { $mock.Kill() }
    $env:CF_PROVIDER_TOKEN_MOCK_RETAIL_TOKEN = $null
    $env:CF_PROVIDER_TOKEN_MOCK_SHOP_TOKEN = $null
}
```

For later runs use the same bindings. Restart both processes together to rotate the tokens. Changing a credential value keeps its reference stable. Reassigning the reference or removing the tenant grant blocks the existing binding. Grant changes take effect after application restart.

## 3. Exercise the API

Send the remaining folders in order. All paths below are relative to `/api/v1/tenants/{tenantId}/sources`.

| Request | Expected behavior |
| --- | --- |
| `POST /` | Atomically register a source and its optional connection |
| `GET /{sourceId}/connection` | Show source ID, provider code, account ID and effective streams |
| `GET /{sourceId}/sync/streams` | List implemented streams allowed by this grant |
| `POST /{sourceId}/sync/{streamName}` | Validate access and fetch one page |
| `PUT /{sourceId}/sync/{streamName}/schedule` | Enable or pause an authorized stream |
| `GET /{sourceId}/sync/{streamName}/schedule` | Inspect success, failures, retry time and enabled state |

**Folder B** checks grants and creates both bindings. The RetailCo request is shown below. For ShopCo use its own tenant and `shop-002`.

```json
{
  "name": "Commerce",
  "type": "REST",
  "connection": {"providerCode": "MOCK_CRM", "accountId": "retail-001"}
}
```

Each provider/account pair can be registered only once across all tenants. A duplicate returns 409 and rolls back the source insert. For a different account register a new source. Repeating folder A or B on the same database will not reset the lab.

**Folder C** pulls the first page of each authorized stream, then enables three schedules. Use the default page size of two. Customer polls run every 30 seconds, orders every 15 seconds. The first scheduled polls are due immediately.

**Folder D** checks the three jobs after they succeed, then pauses them. Allow time for the event worker to project the six receipts. Inspect the database with `docker compose exec postgres psql -U contextfabric -d contextfabric`.

```sql
SELECT sc.provider_account_id, c.external_customer_id, c.name, c.source_version
FROM source_connections sc JOIN customers c USING (tenant_id, source_id)
WHERE c.external_customer_id = 'CUS-101'
ORDER BY sc.provider_account_id;

SELECT sc.provider_account_id, j.stream_name, j.enabled, j.last_error_code,
       j.consecutive_failures, cp.cursor_value, cp.revision
FROM source_connections sc JOIN connector_sync_jobs j USING (tenant_id, source_id)
LEFT JOIN connector_checkpoints cp USING (tenant_id, source_id, stream_name)
ORDER BY sc.provider_account_id, j.stream_name;

SELECT sc.provider_account_id, o.external_order_id, o.status, o.source_version
FROM source_connections sc JOIN orders o USING (tenant_id, source_id);
```

Expect Alex Johnson for RetailCo and Sam Wilson for ShopCo. Only RetailCo should have order `ORD-501`, version 2, PAID. The terminal cursors are `cursor-003`, `order-cursor-002` and `shop-cursor-001`.

## 4. Failure and recovery

| Scenario | Result |
| --- | --- |
| Missing or cross-tenant source | 404 |
| Caller-supplied URL, credential, malformed account ID, WEBHOOK binding or unauthorized stream | 400 |
| Unknown or unapproved account or changed grant | 403 |
| Unbound REST source used for connector work | 409 |
| Missing or malformed token | 503 and scheduled job pauses with `CREDENTIAL_UNAVAILABLE` |
| Provider returns 401 or 403 | Manual sync returns 502 and the job pauses with `PROVIDER_AUTH_FAILED` |
| Provider returns 503 | Existing exponential backoff remains active |

For an authentication failure, keep the provider running with its original tokens and change just one app token before starting the app. Verify that only the corresponding attempted jobs pause. Correct the token and explicitly enable those jobs again. A failed fetch never advances the checkpoint. To simulate an order outage, use `503` as the last mock argument. Tests cover both behaviors.

The registry uses provider code and stream name. Every execution checks tenant ownership and the current grant before opening a checkpoint. The HTTP client resolves the credential just before sending a request to the fixed loopback endpoint. Redirects are disabled. The caller cannot select an upstream destination. The mock is for local use. Incoming API callers still need authentication and tenant authorization before production deployment.

**Interview question** — Why keep the binding immutable? A cursor and source customer ID only have meaning in the dataset that issued them. Reusing either against a different account can skip changes or link unrelated customers.
