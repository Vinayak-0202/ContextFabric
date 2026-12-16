# RetailCo cross-source identity experiment

RetailCo receives one customer snapshot from CRM (`CUS-101`) and another from Commerce (`BUY-501`). Both use the current customer event contract. An explicit link puts both projections in one canonical customer context. A later CRM update changes only the CRM snapshot.

## Start ContextFabric

From PowerShell in the project root, enable the background worker and start the app against local PostgreSQL.

```powershell
$env:CONTEXTFABRIC_PROCESSING_ENABLED = 'true'
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\start-local.ps1
```

The request files use `http://127.0.0.1:8081`. Set `baseUrl` to your actual address if you use another port.

## Endpoints

| Operation | Method and path | Successful response |
| --- | --- | --- |
| Create RetailCo | `POST /api/v1/tenants` | `201` with the tenant UUID |
| Register CRM or Commerce | `POST /api/v1/tenants/{tenantId}/sources` | `201` with the source UUID |
| Submit an initial snapshot or an update | `POST /api/v1/tenants/{tenantId}/sources/{sourceId}/events` | `201` with an event receipt for a new event |
| Check processing | `GET /api/v1/tenants/{tenantId}/sources/{sourceId}/events/{eventId}` | `200` with the current receipt status |
| Read a source projection | `GET /api/v1/tenants/{tenantId}/sources/{sourceId}/customers/{sourceCustomerId}` | `200` with its snapshot and last event ID |
| Create the canonical customer with the CRM projection | `POST /api/v1/tenants/{tenantId}/canonical-customers` | `201` with the canonical UUID and `Location` |
| Link the Commerce projection | `PUT /api/v1/tenants/{tenantId}/canonical-customers/{canonicalId}/identities/{sourceCustomerId}` | `201` with the confirmed mapping |
| Read the linked context | `GET /api/v1/tenants/{tenantId}/canonical-customers/{canonicalId}` | `200` with both linked snapshots |

## Run with Postman or VS Code

1. Import the [Postman collection](../requests/retailco-identity.postman_collection.json) or open the [HTTP request file](../requests/retailco-identity.http) in VS Code with the REST Client extension. Send the requests from top to bottom. Each new run starts by creating a fresh RetailCo tenant.
2. Submit `CRM-EVT-001` through CRM and `ORD-EVT-001` through Commerce. Resend each initial receipt GET until the response body's `status` is `COMPLETED`. An HTTP `200` confirms that the receipt is readable.
3. Run the SQL checkpoint below. Paste the two `customers.id` values into `crmSourceCustomerId` and `commerceSourceCustomerId` in the Postman collection's **Variables** tab or at the top of the `.http` file. The requests capture the tenant UUID, source UUIDs, event receipt UUIDs, and canonical UUID from the API responses.
4. Read both projections, create the canonical customer from CRM, and link Commerce. The write requests use `RETAILCO-CASE-001` as the manual confirmation reference. Read the canonical context now to capture the baseline.
5. Send `CRM-EVT-002` through the CRM source. Resend its receipt GET until `COMPLETED`, then read the same canonical context again. The Postman tests compare the new context with the baseline.

### SQL checkpoint

With the Compose database running, open `psql` from the same PowerShell session you use for local startup.

```powershell
docker compose exec postgres psql -U contextfabric -d contextfabric
```

Replace `<retailTenantId>` with the UUID returned by **Create RetailCo**.

```sql
SELECT id, tenant_id, source_id, external_customer_id, name, source_version
FROM customers
WHERE tenant_id = '<retailTenantId>'
  AND external_customer_id IN ('CUS-101', 'BUY-501')
ORDER BY external_customer_id;
```

Copy `id` from the `CUS-101` row into `crmSourceCustomerId` and from the `BUY-501` row into `commerceSourceCustomerId`. The event receipt UUID belongs to `raw_events` and is used to check processing.

## Expected result

| Projection | Before the CRM update | After the CRM update |
| --- | --- | --- |
| CRM `CUS-101` | Alex Smith, `alex@example.com`, version 1 | Alex Johnson, `alex.new@example.com`, version 2 |
| Commerce `BUY-501` | Alex S., `alex@example.com`, version 1 | Alex S., `alex@example.com`, version 1 |

Both responses have the same `canonicalCustomerId` and two identities. CRM keeps its `sourceCustomerId` and `linkedAt`, and its `lastEventId` points to the receipt ID for `CRM-EVT-002`. The Commerce entry stays identical, including `lastEventId`, `updatedAt`, and `linkedAt`. Identify each entry by `sourceId` when comparing the responses.

## Add Commerce orders and Support tickets

Use the existing RetailCo tenant and Commerce source. Register a `WEBHOOK` source named Support. Submit each payload through `POST /api/v1/tenants/{tenantId}/sources/{sourceId}/events` using the corresponding source's UUID.

Commerce order. The identity experiment already used `ORD-EVT-001` for the Commerce customer event, so use a fresh event ID on that source.

```json
{
  "externalEventId": "ORDER-EVT-001",
  "eventType": "order.created",
  "payload": {
    "orderId": "ORD-501",
    "customerId": "BUY-501",
    "amountMinor": 450000,
    "currency": "INR",
    "status": "CREATED",
    "sourceVersion": 1
  }
}
```

Support ticket.

```json
{
  "externalEventId": "SUP-EVT-001",
  "eventType": "ticket.created",
  "payload": {
    "ticketId": "SUP-201",
    "customerId": "CONTACT-902",
    "subject": "Order not delivered",
    "priority": "HIGH",
    "status": "OPEN",
    "sourceVersion": 1
  }
}
```

Wait for both receipts to reach `COMPLETED`, then read `GET /api/v1/tenants/{tenantId}/canonical-customers/{canonicalId}/context`. The order appears through the linked Commerce customer. To see the ticket, submit a Support `customer.created` snapshot for `CONTACT-902` and link that projection's internal UUID to the same canonical customer. Use a confirmed evidence reference for the lab's synthetic contact, such as `RETAILCO-CASE-001`. The existing ticket appears when the link is present.

To practice version handling, submit a complete `order.updated` or `ticket.updated` snapshot with version 2 and a fresh event ID. Then submit a version 1 snapshot with another fresh ID. Both receipts reach `COMPLETED`, and the context still shows version 2 and its event UUID.

### Run the eight-step Postman lab

Import the [RetailCo business lab collection](../requests/retailco-business-lab.postman_collection.json). Copy `retailTenantId`, `crmSourceId`, `commerceSourceId`, and `canonicalCustomerId` from the identity experiment into the new collection's **Variables** tab. Set `baseUrl` to the running app and enable processing. Start with a canonical customer that has the CRM and Commerce identities. If an earlier business lab already linked Support or a newer `ORD-501` snapshot exists, run the original identity setup for a fresh baseline.

Send the folders in order. Resend each receipt GET until its body reports `COMPLETED`. The collection captures the receipt IDs and the new Support source UUID.

1. **Submit an order.** Check the identity baseline and send `ORD-501` version 1 for Commerce customer `BUY-501`.
2. **Verify processing.** Wait for completion and check the order in unified context. The first SQL query below verifies the row directly.
3. **Register a Support source.** Send the registration once and use the saved `supportSourceId`.
4. **Submit a support ticket.** Wait for `SUP-201` for `CONTACT-902` to complete. Check that it is still absent from canonical context.
5. **Submit the Support customer.** Wait for `CONTACT-902` to complete. Run the second SQL query below and paste its `id` into `supportSourceCustomerId`. Then send the projection GET.
6. **Link Support identity.** Send the link with the saved source customer UUID and the lab evidence reference.
7. **Retrieve unified context.** Verify three linked identities, `ORD-501`, and `SUP-201`.
8. **Update the order.** Submit version 2, wait for completion, and save the resulting snapshot. Submit the older version 1 with `ORDER-EVT-003` and wait for completion. The last request verifies that the version 2 snapshot, including its UUID, last event ID, and update time, is unchanged.

Use `docker compose exec postgres psql -U contextfabric -d contextfabric` for both SQL checkpoints. Substitute the IDs from the collection variables.

```sql
SELECT id, external_order_id, status, source_version, last_event_id
FROM orders
WHERE tenant_id = '<retailTenantId>'
  AND source_id = '<commerceSourceId>'
  AND external_order_id = 'ORD-501';

SELECT id, source_version, last_event_id
FROM customers
WHERE tenant_id = '<retailTenantId>'
  AND source_id = '<supportSourceId>'
  AND external_customer_id = 'CONTACT-902';
```

The [business context Postman collection](../requests/business-context.postman_collection.json) and [VS Code REST Client file](../requests/business-context.http) contain reusable examples for the four event types, their receipts, and the unified context endpoint.
