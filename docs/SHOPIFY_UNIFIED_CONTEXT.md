# Shopify.co unified customer context

The Commerce and Support customer projections are required to show their activity under a canonical customer. Order and ticket ingestion can complete before those projections exist. Each activity row records an external customer reference from its source, and the canonical customer sees that row once the matching source customer is linked.

## How the worker processes snapshots

1. The ingestion POST records the event under one tenant and source in `raw_events`. A new event gets a receipt with status `RECEIVED`.
2. The worker claims the event. `RoutingEventProcessor` selects the customer, order, or ticket handler using `eventType`. Source registration identifies who supplied the event.
3. The handler validates the full snapshot and applies it to its own projection table. The projection write and the fenced transition to `COMPLETED` commit in one transaction. The event receipt GET reports that lifecycle status.
4. The context query follows the canonical identity mappings to the linked customer projections. It joins the activity on the same tenant, source, and external customer ID. Adding a link makes the already processed activity visible on the next read.

| Event types | Projection table | Source-scoped business key | Relationship |
| --- | --- | --- | --- |
| `customer.created`, `customer.updated` | `customers` | `payload.customerId` | Its internal `customers.id` is used for the canonical link |
| `order.created`, `order.updated` | `orders` | `payload.orderId` | `payload.customerId` references a customer from the same source |
| `ticket.created`, `ticket.updated` | `support_tickets` | `payload.ticketId` | `payload.customerId` references a customer from the same source |

A newer `sourceVersion` updates the same projection UUID. An older snapshot or an identical snapshot at the same version completes without changing the stored state. Different content at the same version follows the worker's business-failure retry policy.

The receipt UUID identifies a raw event. The source customer UUID identifies one projected customer. The canonical UUID identifies a group of source customers. In this lab, one canonical group will contain CRM `CUS-101`, Commerce `BUY-501`, and Support `CONTACT-902`.

## Run the Postman collection

Import [Shopify.co unified context](../requests/shopify-unified-context.postman_collection.json). Run ContextFabric with PostgreSQL and scheduling enabled.

```powershell
$env:CONTEXTFABRIC_PROCESSING_ENABLED = 'true'
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\start-local.ps1
```

The collection defaults to `http://127.0.0.1:8081`. Change `baseUrl` if needed. Run the numbered requests in order. Resend each receipt GET until its body reports `COMPLETED`. At the checkpoint after request 14, copy the three customer UUIDs into the collection variables. The tenant, source, receipt, and canonical IDs are saved from their API responses.

## Complete API sequence

Request 1 uses the full path shown. Requests 2–22 use the prefix `/api/v1/tenants/{tenantId}`.

| Request | Method and path | Expected result |
| --- | --- | --- |
| 01 | `POST /api/v1/tenants` | Register `Shopify.co` and save `tenantId` |
| 02 | `POST /sources` | Register Shopify CRM and save `crmSourceId` |
| 03 | `POST /sources` | Register Shopify Commerce and save `commerceSourceId` |
| 04 | `POST /sources` | Register Shopify Support and save `supportSourceId` |
| 05 | `POST /sources/{commerceSourceId}/events` | Ingest `order.created` for `ORD-501` and `BUY-501` |
| 06 | `GET /sources/{commerceSourceId}/events/{orderReceiptId}` | Wait for the order to complete |
| 07 | `POST /sources/{supportSourceId}/events` | Ingest `ticket.created` for `SUP-201` and `CONTACT-902` |
| 08 | `GET /sources/{supportSourceId}/events/{ticketReceiptId}` | Wait for the ticket to complete |
| 09 | `POST /sources/{crmSourceId}/events` | Ingest `customer.created` for `CUS-101` |
| 10 | `GET /sources/{crmSourceId}/events/{crmCustomerReceiptId}` | Wait for the CRM customer to complete |
| 11 | `POST /sources/{commerceSourceId}/events` | Ingest `customer.created` for `BUY-501` |
| 12 | `GET /sources/{commerceSourceId}/events/{commerceCustomerReceiptId}` | Wait for the Commerce customer to complete |
| 13 | `POST /sources/{supportSourceId}/events` | Ingest `customer.created` for `CONTACT-902` |
| 14 | `GET /sources/{supportSourceId}/events/{supportCustomerReceiptId}` | Wait for the Support customer to complete |
| 15 | `GET /sources/{crmSourceId}/customers/{crmSourceCustomerId}` | Verify the CRM projection UUID after the SQL checkpoint |
| 16 | `GET /sources/{commerceSourceId}/customers/{commerceSourceCustomerId}` | Verify the Commerce projection UUID |
| 17 | `GET /sources/{supportSourceId}/customers/{supportSourceCustomerId}` | Verify the Support projection UUID |
| 18 | `POST /canonical-customers` | Create the canonical customer from CRM and save `canonicalCustomerId` |
| 19 | `GET /canonical-customers/{canonicalCustomerId}/context` | Verify one identity and two empty activity lists before linking |
| 20 | `PUT /canonical-customers/{canonicalCustomerId}/identities/{commerceSourceCustomerId}` | Explicitly link `BUY-501` using `SHOPIFY-LAB-001` |
| 21 | `PUT /canonical-customers/{canonicalCustomerId}/identities/{supportSourceCustomerId}` | Explicitly link `CONTACT-902` using the same case reference |
| 22 | `GET /canonical-customers/{canonicalCustomerId}/context` | Verify three identities, `ORD-501`, and `SUP-201` with the original activity receipt UUIDs |

### SQL checkpoint after request 14

Open PostgreSQL with `docker compose exec postgres psql -U contextfabric -d contextfabric`. Substitute the UUIDs saved in Postman in the query below.

```sql
SELECT source_id, external_customer_id, id AS source_customer_id, last_event_id
FROM customers
WHERE tenant_id = '<tenantId>'
  AND (source_id, external_customer_id) IN (
    ('<crmSourceId>'::uuid, 'CUS-101'),
    ('<commerceSourceId>'::uuid, 'BUY-501'),
    ('<supportSourceId>'::uuid, 'CONTACT-902')
  )
ORDER BY external_customer_id;
```

Copy `source_customer_id` for `CUS-101` into `crmSourceCustomerId`, `BUY-501` into `commerceSourceCustomerId`, and `CONTACT-902` into `supportSourceCustomerId`. The `last_event_id` column should match the receipt UUID for the corresponding customer event.
