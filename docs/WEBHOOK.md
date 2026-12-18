# Signed webhook lab

To test with Postman, use the [Postman walkthrough](WEBHOOK_POSTMAN.md) and [importable collection](../requests/webhook.postman_collection.json). The steps below use the standalone Java sender.

An external application can now push a customer, order or ticket change as soon as it happens. ContextFabric verifies the delivery, saves the event and returns a receipt. The existing worker projects the snapshot asynchronously. The receipt and projection are two separate checkpoints.

Keep this lab on loopback. Only the webhook route verifies these signatures. Other routes, including direct ingestion through `/events`, still need application-wide authentication and authorization before public deployment.

## 1. Start ContextFabric

Use the [local setup](../README.md) with Docker Desktop, Java 21 and the repository root as the working directory. In PowerShell terminal A, enable the worker and start the app.

```powershell
$env:CONTEXTFABRIC_PROCESSING_ENABLED = 'true'
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\start-local.ps1
```

## 2. Register the sender and create a local key

In PowerShell terminal B, run the following once. Keep this terminal open to reuse the IDs. For an existing tenant and registered `WEBHOOK` source, set `$tenantId` and `$sourceId` to their IDs instead.

```powershell
$tenants = 'http://127.0.0.1:8081/api/v1/tenants'
$tenantId = (Invoke-RestMethod -Method Post -Uri $tenants -ContentType 'application/json' -Body '{"name":"Webhook lab"}').id
$sourceId = (Invoke-RestMethod -Method Post -Uri "$tenants/$tenantId/sources" -ContentType 'application/json' -Body '{"name":"Support","type":"WEBHOOK"}').id
```

Generate a different key for each new source. The application and [mock sender](../src/test/java/com/contextfabric/connector/webhook/MockWebhookSender.java) share the Git-ignored `.env.webhooks` file for this local exercise. Keep it private. Skip this step if the source already has a key.

```powershell
$keyBytes = New-Object byte[] 32
$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
try { $rng.GetBytes($keyBytes) } finally { $rng.Dispose() }
$key = [BitConverter]::ToString($keyBytes).Replace('-', '').ToLowerInvariant()
Add-Content -LiteralPath .env.webhooks -Encoding Ascii -Value "contextfabric.webhook.secrets.$sourceId=$key"
Remove-Variable key, keyBytes
```

**Restart the app in terminal A** with the same command from step 1. Spring loads the file at startup. A missing key fails authentication. Blank keys or keys shared by two sources fail startup.

## 3. Send a ticket and read its receipt

In terminal B, run the sender from the repository root. The first line shows the HTTP status. The next line contains the receipt.

```powershell
$sender = 'src/test/java/com/contextfabric/connector/webhook/MockWebhookSender.java'
$reply = java $sender $tenantId $sourceId
$reply
$receipt = $reply[1] | ConvertFrom-Json
Invoke-RestMethod -Uri "$tenants/$tenantId/sources/$sourceId/events/$($receipt.id)"
```

The first delivery returns HTTP 201 after the database commit. Repeat the GET until the status reaches `COMPLETED`. If it stays `RECEIVED`, check that the worker is enabled. The default event creates ticket `SUP-501` for `CONTACT-902` at version 1. The ticket can arrive before its customer. To see it in unified context, ingest that customer under **the same tenant and source** and link the source customer UUID to the canonical customer.

## 4. Retry and update

Run `java $sender $tenantId $sourceId` again. It signs a fresh delivery of the same event. Expect HTTP 200 with the original receipt ID. Retrying after a timeout is safe when the original event ID and content are preserved.

To resolve the ticket, send a new event with a higher source version and the full current snapshot. The sender signs the file bytes exactly as written.

```powershell
$update = Join-Path $env:TEMP 'contextfabric-ticket-update.json'
@'
{
  "eventId": "SUP-EVT-502",
  "type": "ticket.updated",
  "data": {
    "ticketId": "SUP-501",
    "customerId": "CONTACT-902",
    "subject": "Product delivery delayed",
    "priority": "HIGH",
    "status": "RESOLVED",
    "sourceVersion": 2
  }
}
'@ | Set-Content -LiteralPath $update -Encoding Ascii
java $sender $tenantId $sourceId $update
```

Check the new receipt. After processing, the ticket retains its internal UUID and has status `RESOLVED`. To try a conflict, change the status in the file while keeping `SUP-EVT-502` and send again. Expect HTTP 409. The event ID identifies a delivery across retries. The source version orders distinct snapshots of one ticket.

## Wire contract and debugging

```http
POST /api/v1/tenants/{tenantId}/sources/{sourceId}/webhooks
Content-Type: application/json
X-Webhook-Timestamp: <Unix seconds>
X-Webhook-Signature: sha256=<64 hex digits>
```

This lab defines its own provider protocol. Use the configured key text as UTF-8 bytes. Compute HMAC-SHA256 over the timestamp header text, one ASCII period and the exact body bytes, including whitespace and any final newline. Encode the result in hex. The receiver checks the signature with a timing-safe comparison before parsing JSON. See [GitHub’s webhook validation guide](https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries) for the underlying HMAC and comparison principles.

The adapter maps `eventId`, `type` and `data` to `externalEventId`, `eventType` and `payload`. It validates the ingestion request before calling the existing ingestion service. Business rules such as valid ticket priorities run later in the worker.

| HTTP | What to check |
| --- | --- |
| 400 | Use a registered WEBHOOK source and a valid signed envelope with string IDs and type, plus an object for data. |
| 401 | Check the key, both headers, exact body bytes and clock. The timestamp can be at most 300 seconds ahead or behind. |
| 404 | Confirm that the source belongs to this tenant. |
| 409 | A previous delivery used this event ID with different content. |
| 413 | The body exceeds 256 KiB, even with chunked transfer. |
| 415 | Send application/json. |

Run `mvn -Dtest=WebhookApiTests test` with Docker running to exercise the receiver against PostgreSQL.
