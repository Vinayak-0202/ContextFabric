# Test signed webhooks in Postman

[Import the M7b webhook collection](../requests/webhook.postman_collection.json). It contains 17 numbered requests. Complete **01–08** for a successful delivery, retry, conflict and update. Use **09–12** to test rejection and **13–17** to see the ticket in unified context. The [standalone Java sender](WEBHOOK.md) is optional.

Keep the service on loopback. The existing manual ingestion and management routes still lack application-wide authentication. Use a dedicated lab tenant and a fresh development key.

## 1. Start the app and import the collection

1. Start Docker Desktop. In a PowerShell terminal at the repository root, run the following commands. See [local setup](../README.md#build-and-run) if this is your first start.

   ```powershell
   $env:CONTEXTFABRIC_PROCESSING_ENABLED = 'true'
   powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\start-local.ps1
   ```

2. Open Postman desktop. Choose **Import**, select `requests/webhook.postman_collection.json` and open **ContextFabric | M7b signed webhooks**.
3. Select **No environment**. The collection defaults to `whBaseUrl = http://127.0.0.1:8081`. Adjust the port if you started the server on a different one.
4. Use **Send** on each numbered request individually. Check **Test Results** after each response. Pause for key configuration after 02 and for an optional SQL lookup after 14.

## 2. Register the tenant and source

Open folder **A**. The collection saves each response ID under its **Variables** tab.

| Request | HTTP endpoint | Expected result |
| --- | --- | --- |
| 01 | `POST /api/v1/tenants` | 201 creates Shopify.co Webhook Lab and saves `whTenantId`. |
| 02 | `POST /api/v1/tenants/{tenantId}/sources` | 201 creates Support with type `WEBHOOK` and status `REGISTERED`. Saves `whSourceId`. |

Copy **id** from response 02. Every registration generates a new source UUID that needs its own key. Avoid rerunning 01 or 02 during a retry.

If you already registered a WEBHOOK source, skip 01 and 02 and set `whTenantId` and `whSourceId` manually in this collection. Use the matching existing key if you have one. A previous run with the same event IDs may return 200 for 03 and 07.

## 3. Configure the same signing key on both sides

### ContextFabric

In a second PowerShell terminal at the repository root, run this block once for a new source. Paste the source UUID when prompted. The block generates 32 random bytes and writes the key to the Git-ignored `.env.webhooks`. It leaves an existing entry unchanged.

```powershell
$sourceId = [guid]::Parse((Read-Host 'Paste the source id from response 02')).ToString()
$property = "contextfabric.webhook.secrets.$sourceId"
if ((Test-Path -LiteralPath .env.webhooks) -and (Select-String -LiteralPath .env.webhooks -SimpleMatch "$property=" -Quiet)) {
    Write-Host 'A key already exists for this source. Use that entry.'
} else {
    $bytes = New-Object byte[] 32
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
    $key = [BitConverter]::ToString($bytes).Replace('-', '').ToLowerInvariant()
    Add-Content -LiteralPath .env.webhooks -Encoding Ascii -Value "$property=$key"
    Remove-Variable key, bytes
}
Write-Host "Local Vault secret name is cf-webhook-$sourceId"
```

In the first terminal, stop the app with **Ctrl+C** and rerun the commands in step 1. Spring loads this file at startup. Keep PostgreSQL and its data intact.

### Postman

1. Open the local `.env.webhooks` file in your editor. Find the line for the source UUID from 02. Copy only the 64 characters to the right of `=`.
2. Open **Postman Local Vault** and add a secret. Use the exact name printed by PowerShell, `cf-webhook-<source UUID>`, replacing the entire placeholder including both brackets. Paste the copied key as the value. Keep it out of the collection, environments, screenshots and Git.
3. In **Local Vault → Settings**, enable **Allow Vault secrets in scripts**. Review the collection's **Scripts → Pre-request** code. On the first signed request, grant access to this collection only. If prompted, send 03 again after granting access.

The collection uses [Postman Vault scripts](https://learning.postman.com/docs/tests-and-scripts/write-scripts/postman-sandbox-reference/pm-vault) and [Web Crypto](https://learning.postman.com/docs/tests-and-scripts/write-scripts/postman-sandbox-reference/pm-require). Use the desktop app for this walkthrough. Newman and the Postman CLI cannot read Local Vault through `pm.vault`.

## 4. Deliver and resolve a ticket

Open folder **B**. The following paths are relative to `/api/v1/tenants/{{whTenantId}}/sources/{{whSourceId}}`.

| Request | HTTP endpoint | What the test checks |
| --- | --- | --- |
| 03 | `POST /webhooks` | 201 accepts `SUP-EVT-501` and saves `whCreatedReceipt`. The snapshot is `SUP-501`, OPEN, version 1. |
| 04 | `GET /events/{{whCreatedReceipt}}` | 200 and status `COMPLETED`. |
| 05 | `POST /webhooks` | 200 returns the same receipt UUID for a signed retry. |
| 06 | `POST /webhooks` | 409 rejects a changed priority with the original event ID. This is a passing test. |
| 07 | `POST /webhooks` | 201 accepts `SUP-EVT-502` with the same ticket ID, status RESOLVED and version 2. Saves `whUpdatedReceipt`. |
| 08 | `GET /events/{{whUpdatedReceipt}}` | 200 and status `COMPLETED` for the new receipt. |

**Repeat each receipt GET until it passes.** A POST returning 201 confirms PostgreSQL committed the raw event. The worker still needs to project the snapshot. A GET can return 200 with `RECEIVED` or `PROCESSING` while the work is pending. The test waits for you to see `COMPLETED` before moving on.

Request 03 sends this provider envelope.

```json
{
  "eventId": "SUP-EVT-501",
  "type": "ticket.created",
  "data": {
    "ticketId": "SUP-501",
    "customerId": "CONTACT-902",
    "subject": "Product delivery delayed",
    "priority": "HIGH",
    "status": "OPEN",
    "sourceVersion": 1
  }
}
```

The collection script sets `X-Webhook-Timestamp` to Unix seconds and `X-Webhook-Signature` to `sha256=` followed by the hexadecimal HMAC-SHA256. The input is the timestamp, one period and the exact raw JSON body. Both sides use the configured key text as UTF-8. Do not add manual signature headers. On retry, keep the event ID and content unchanged. For a genuine update, supply a new event ID and a higher snapshot version.

## 5. Check rejection paths

In folder **C**, each request posts to the same webhook endpoint. Green tests here mean the server rejected the delivery.

| Request | Deliberate problem | Expected HTTP |
| --- | --- | --- |
| 09 | One signature digit changed after signing | 401 |
| 10 | Correct signature with an expired timestamp | 401 |
| 11 | Missing signature | 401 |
| 12 | Correct signature with `data` as an array | 400 |

For a database check, run `docker compose exec postgres psql -U contextfabric -d contextfabric`. Set the two psql variables below using the actual UUIDs from 01 and 02. Keep this session open for step 6.

```sql
\set tenant 'paste-whTenantId-here'
\set source 'paste-whSourceId-here'

SELECT external_event_id, status, id
FROM raw_events
WHERE tenant_id = :'tenant' AND source_id = :'source'
ORDER BY received_at;

SELECT external_ticket_id, external_customer_id, status, source_version, last_event_id
FROM support_tickets
WHERE tenant_id = :'tenant' AND source_id = :'source'
  AND external_ticket_id = 'SUP-501';
```

A fresh run through 12 has two completed receipts and one ticket. Its status is `RESOLVED`, version is 2 and `last_event_id` equals `whUpdatedReceipt`. The rejected requests created no receipts.

## 6. Optional — verify unified context

In folder **D**, send 13 to create `CONTACT-902` via the same signed endpoint. Repeat 14 until its receipt reaches `COMPLETED`. The ticket can arrive first because its relationship uses the tenant, source and external customer ID.

In the same psql session, run the following query using the new receipt UUID from 13.

```sql
\set receipt 'paste-whCustomerReceipt-here'
SELECT id, external_customer_id, last_event_id
FROM customers
WHERE tenant_id = :'tenant' AND source_id = :'source'
  AND external_customer_id = 'CONTACT-902'
  AND last_event_id = :'receipt';
```

Copy **customers.id** into the collection variable **whSourceCustomerId** and save it. The customer lookup API requires that internal UUID. The event receipt UUID identifies a row in `raw_events`. Using it as a customer UUID causes a 404.

| Request | HTTP endpoint under `/api/v1/tenants/{{whTenantId}}` | Expected result |
| --- | --- | --- |
| 15 | `GET /sources/{{whSourceId}}/customers/{{whSourceCustomerId}}` | 200 confirms the projected customer and its receipt. |
| 16 | `POST /canonical-customers` | 201 creates a canonical customer and links the Support identity. Saves `whCanonicalId`. A retry returns 200. |
| 17 | `GET /canonical-customers/{{whCanonicalId}}/context` | 200 includes CONTACT-902 and one matching SUP-501 at version 2 with status RESOLVED. |

The ticket appears through the current identity mapping. You do not need to resend it after linking.

## Troubleshooting

- **Connection refused** — Confirm the app started on the same loopback port as `whBaseUrl`.
- **Vault error** — Check the exact secret name, collection permissions and script access in Local Vault.
- **Unexpected 401** — Compare the source UUID to the key entry, check for whitespace, restart the app after editing the file and keep the machine clock within five minutes of the server.
- **Receipt stays RECEIVED** — Enable processing in the PowerShell session that starts the app. If processing fails, inspect `attempt_count` and `last_error_code` on the matching `raw_events` row.
- **Unexpected 404** — Verify tenant and source ownership. At 15, use the projected customer UUID from the SQL lookup.
- **Unexpected 409** — Check whether the same source already used that event ID for different content. Run 01 and 02 with a fresh key for a clean exercise.
