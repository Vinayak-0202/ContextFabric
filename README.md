# ContextFabric

A reliable, real-time, multi-tenant data ingestion, processing and context delivery platform. We begin with a single Spring Boot application and evolve the architecture as requirements emerge.

## Requirements

- JDK 21
- Docker for integration tests and Docker Compose for local PostgreSQL
- Internet access on the first build to download Maven, dependencies, and Docker test images

The Maven wrapper is included; a separate Maven installation is unnecessary.

## Build and run

Start Docker Desktop. From PowerShell in the repository root, run the local launcher.

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\start-local.ps1
```

The launcher reuses the existing PostgreSQL container, checks its database login, and starts Spring Boot on port `8081` with the JVM timezone set to UTC. For a new database, set `CF_DB_PASSWORD` in the local `.env` file or in PowerShell before running the launcher. To choose another HTTP port, append `-Port <number>` to the command.

Check application health in another terminal:

```powershell
Invoke-RestMethod http://127.0.0.1:8081/actuator/health
```

The response should include `status: UP`. Stop the application with Ctrl+C.

### Run Maven directly

Set `CF_DB_PASSWORD` in the same terminal you'll use to run Maven. For an existing database, enter the password already assigned to the `contextfabric` PostgreSQL role. For a fresh database, choose a local development password.

```powershell
$dbPassword = Read-Host 'ContextFabric PostgreSQL password' -AsSecureString
$env:CF_DB_PASSWORD = [pscredential]::new('contextfabric', $dbPassword).GetNetworkCredential().Password
Remove-Variable dbPassword
docker compose up -d --wait --no-recreate postgres
.\mvnw.cmd spring-boot:run
```

On Linux/macOS, use `./mvnw` instead of `.\mvnw.cmd`.

Compose publishes PostgreSQL at `127.0.0.1:5433`, and Flyway connects on startup to apply database migrations. If startup fails with SQLSTATE `28P01`, check the password in the terminal running Maven. Compose can read a local `.env` file, while Maven inherits exported variables from its parent shell. PostgreSQL applies `POSTGRES_PASSWORD` when initializing an empty data directory. An existing volume retains the role password across container restarts.

If PostgreSQL rejects `Asia/Calcutta` with SQLSTATE `22023`, set a JVM timezone in the same PowerShell session before rerunning Maven. PostgreSQL JDBC sends the JVM timezone when it opens a connection.

```powershell
$env:JAVA_TOOL_OPTIONS = "$env:JAVA_TOOL_OPTIONS -Duser.timezone=UTC".Trim()
```

Run the packaged application with:

```powershell
java -jar target/contextfabric-0.0.1-SNAPSHOT.jar
```

The application binds to `127.0.0.1` for local development. `/` returns HTTP 404. If port 8080 is occupied, set `$env:SERVER_PORT = '8081'` before starting the application and use port 8081 in the health check.

## Automated integration tests

Start Docker and run `.\mvnw.cmd verify` from the project root. On Linux or macOS, run `./mvnw verify`. The tests use Testcontainers to start PostgreSQL 17 on a dynamically assigned port. Spring Boot injects the database connection details through `@ServiceConnection`, and Flyway applies the application migrations before tests run. The suite runs independently of Docker Compose and `CF_DB_PASSWORD`.

The suite covers tenant onboarding, source registration and lookup, tenant isolation, ingestion, customer projection, and worker claim and recovery behavior. Use `.\mvnw.cmd -Dtest=SourceServiceTests test` for concurrent source registration and rollback, or `.\mvnw.cmd "-Dtest=EventWorkRepositoryTests,EventWorkerTests,CustomerProjectionTests" test` for processing.

## Pull customer and order changes

Manual pulls, scheduled pulls, reconciliation previews, run steps and repairs share one PostgreSQL token bucket per provider account. See the [Day 22 quota lab](docs/DAY22_PROVIDER_QUOTAS.md) for rate settings, HTTP 429 responses and scheduler recovery.

**Before upgrading to V9**, stop all older application instances. Legacy jobs are paused and their checkpoints are preserved. Register new connected sources to pull changes. Existing sources still support direct event ingestion.

Use the [Day 21 provider account guide](docs/DAY21_PROVIDER_ACCOUNTS.md) and [Postman collection](requests/day21-provider-accounts.postman_collection.json). Create both tenants, configure their grants using the [operator template](provider-accounts.example.properties), then register a REST source with its approved provider and account ID. Supply tokens to the app and mock through environment variables. Keep personal configuration in the ignored `.env.providers` file.

Under `/api/v1/tenants/{tenantId}/sources/{sourceId}`, use `GET /connection` to inspect a binding and `GET /sync/streams` to list authorized streams. Use `POST /sync/{streamName}` for a single page or `PUT /sync/{streamName}/schedule` to configure polling. GET on the schedule path shows the next run, last success and retry state. RetailCo supports customers and orders. ShopCo supports customers only.

## Preview customer reconciliation

After the first MOCK_CRM customer sync, send an empty `POST /api/v1/tenants/{tenantId}/sources/{sourceId}/sync/customer-changes/reconciliation/preview`. The preview compares one historical page with raw receipts. It leaves business data and the live checkpoint unchanged. Only `COMPLETED` contains comparison results. See the [Day 23 lab](docs/DAY23_RECONCILIATION.md) to reproduce a missed change and interpret the report.

## Recover selected missing receipts

Use `POST /api/v1/tenants/{tenantId}/sources/{sourceId}/sync/customer-changes/reconciliation/repair`. Copy `checkpointRevision` from a completed preview into `expectedCheckpointRevision` and supply the selected `externalEventIds`. Each successful request commits a repair audit and any new receipts together. The worker processes those receipts normally. See the [Day 24 recovery lab](docs/DAY24_RECOVERY.md) for the request, the opt-in `omit-102-once` mock scenario and verification queries. Keep the lab on loopback pending caller authorization.

## Reconcile multiple customer pages

After customer sync, send `POST /api/v1/tenants/{tenantId}/sources/{sourceId}/sync/customer-changes/reconciliation/runs` to capture the current checkpoint. Each `POST /runs/{runId}/step` under the same reconciliation path compares one page using the expected run revision. Get the saved progress after a restart and continue from that revision. Runs leave the live checkpoint and receipts untouched. See the [Day 25 restart lab](docs/DAY25_RECONCILIATION_RUNS.md) and [Postman collection](requests/day25-reconciliation-runs.postman_collection.json).

## Run reconciliation automatically

Set `contextfabric.reconciliation.scheduling.enabled=true` on a worker instance and send `{"executionMode":"AUTOMATIC"}` to the same run creation endpoint. Follow progress with `GET /runs/{runId}`. PostgreSQL stores the next attempt and worker lease. With scheduling disabled, automatic runs stay queued. See the [Day 26 worker and restart lab](docs/DAY26_AUTOMATIC_RECONCILIATION.md) and [Postman collection](requests/day26-automatic-reconciliation.postman_collection.json).

## Receive signed webhooks

Import the [signed webhook Postman collection](requests/webhook.postman_collection.json) and follow the [step-by-step guide](docs/WEBHOOK_POSTMAN.md). It covers source registration, local signing keys, delivery, retries, rejection tests and unified context. The [Java sender lab](docs/WEBHOOK.md) exercises the same endpoint at `POST /api/v1/tenants/{tenantId}/sources/{sourceId}/webhooks`.

## Run the processing worker locally

Scheduling is disabled by default. In PowerShell, enable it before starting ContextFabric.

```powershell
$env:CONTEXTFABRIC_PROCESSING_ENABLED = 'true'
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\start-local.ps1
```

Submit an event using [requests/ingestion.http](requests/ingestion.http). The initial POST returns `RECEIVED`. Send the receipt GET again after the worker polls to see `COMPLETED`. An equivalent POST retry returns the current status with the same event ID and original `receivedAt`. Each poll recovers up to 50 expired claims and processes one event. Claims last 30 seconds, with up to three attempts and retry delays of 5 and 10 seconds.

The worker accepts `customer.created` and `customer.updated` as full snapshots. Send nonblank strings for `customerId` (up to 200 characters), `name` (200), and `email` (320), plus a positive 64-bit JSON integer `sourceVersion`. Increase the version for changes from the same source. Use a fresh external event ID for each snapshot.

Newer snapshots update the source-scoped customer, its last applied event reference, and `updated_at`. The original `created_at` stays fixed. Older snapshots and identical snapshots at the same version complete without changing the customer. Conflicting content at the same version, invalid payloads, and unsupported event types follow the worker's retry policy.

## Cross-source customer context

The identity API links existing customer projections within a tenant. Use the internal customer UUID from the `customers` table. Each write requires a confirmed match and a non-sensitive `evidenceRef` of up to 200 characters, such as `CASE-001`.

All paths below start with `/api/v1/tenants/{tenantId}`.

| Method and path | Request body | Result |
| --- | --- | --- |
| `GET /sources/{sourceId}/customers/{customerId}` | | `200` with the source projection |
| `POST /canonical-customers` | `{"sourceCustomerId":"<uuid>","evidenceRef":"CASE-001"}` | `201` with the canonical customer and its `Location`, or `200` with the existing group |
| `PUT /canonical-customers/{canonicalId}/identities/{sourceCustomerId}` | `{"evidenceRef":"CASE-002"}` | `201` for a new link, `200` for a repeated link to the same group, or `409` for conflicting membership |
| `GET /canonical-customers/{canonicalId}` | | `200` with the current linked projections ordered by source UUID and customer UUID |
| `GET /canonical-customers/{canonicalId}/context` | | `200` with linked identities and up to 20 recent orders and 20 recent support tickets |

To combine CRM and commerce records, create a group from the CRM projection, then link the commerce projection using the returned canonical `id`. The context response includes each source's profile fields, source version, last applied event, `updatedAt`, and `linkedAt`. Repeated requests preserve the original link evidence. Missing and wrong-tenant resources return `404`. The endpoints are for local development.

Submit `order.created`, `order.updated`, `ticket.created`, and `ticket.updated` through the same ingestion API. Send the complete current snapshot with each event. The unified context resolves activity through a linked customer from the activity's own source. Orders and tickets each use newest-update-first ordering with an internal UUID tie-breaker. The `ordersHasMore` and `ticketsHasMore` flags indicate whether each preview was truncated.

Use the [business context Postman collection](requests/business-context.postman_collection.json) or [VS Code REST Client requests](requests/business-context.http) for the order and ticket events, their receipts, and unified context. The [RetailCo lab collection](requests/retailco-business-lab.postman_collection.json) walks through all eight steps using an existing CRM and Commerce baseline. Follow the [RetailCo experiment guide](docs/RETAILCO_IDENTITY_EXPERIMENT.md#run-the-eight-step-postman-lab) for the setup and SQL checkpoints.

For a fresh setup, the [Shopify.co Postman collection](requests/shopify-unified-context.postman_collection.json) starts at tenant registration and verifies the final unified context. The [Shopify.co guide](docs/SHOPIFY_UNIFIED_CONTEXT.md) lists all 22 requests and explains the customer, order, and ticket processing flow.

## Starting structure

- `pom.xml`: Spring Boot 4.2.0, Java 21, dependencies and build configuration.
- `src/main/java/com/contextfabric/ContextFabricApplication.java`: application entry point and component scan root.
- `src/main/resources/application.properties`: application configuration.
- `src/test/java/com/contextfabric/ContextFabricApplicationTests.java`: application context startup smoke test.
- `learning/PROGRESS.md`: project milestones and learning checkpoints.

Web MVC provides request routing and embedded Tomcat. Validation checks incoming registration requests through `@Valid` and Jakarta constraints. Actuator provides health diagnostics. The test starters supply JUnit and MVC testing support.

## Tenant onboarding

| Method | Endpoint | Success |
| --- | --- | --- |
| POST | `/api/v1/tenants` | 201 with `id`, `name`, and a `Location` header |
| GET | `/api/v1/tenants/{tenantId}` | 200 with `id` and `name` |

```powershell
$tenantsUrl = 'http://127.0.0.1:8081/api/v1/tenants'
$tenant = Invoke-RestMethod -Method Post -Uri $tenantsUrl -ContentType 'application/json' -Body '{"name":"RetailCo"}'
Invoke-RestMethod -Uri "$tenantsUrl/$($tenant.id)"
```

New tenants receive a server-generated UUID. Use the returned ID when registering sources. A missing, blank, or overlong name returns 400. An unknown tenant ID returns 404. These operations are for local development. Administrator authorization is part of the security milestone.

Open [requests/tenants.http](requests/tenants.http) in VS Code REST Client and send the requests in order. It captures tenant and source IDs from the POST responses, so the checks work without seed data. For the restart check, restart ContextFabric against the same PostgreSQL database and send the final GET. See [Automated integration tests](#automated-integration-tests) for the concurrency and rollback checks.

## Source registrations

For a fresh local database, start the app so Flyway creates the tables. In another PowerShell terminal, add the tenants used by the example requests.

```powershell
@'
INSERT INTO tenants (id, name)
VALUES ('T-001', 'Local Tenant One'), ('T-002', 'Local Tenant Two')
ON CONFLICT (id) DO NOTHING;
'@ | docker exec -i contextfabric-postgres psql -X -v ON_ERROR_STOP=1 -U contextfabric -d contextfabric
```

### Try from VS Code

1. Install [REST Client by Huachao Mao](https://marketplace.visualstudio.com/items?itemName=humao.rest-client) (`humao.rest-client`).
2. Start the application with the [local launcher](#build-and-run).
3. Open [requests/sources.http](requests/sources.http).
4. Click **Send Request** above `Register REST source` first, then try retrieval and listing. REST Client captures the generated ID from the named registration response, so no copying is needed.
5. Try the remaining requests to check validation and tenant scoping. Each request states its expected HTTP status.

The file uses the standard `.http` extension supported by REST Client. Change `@baseUrl` if you run on another port. Use the same source ID to retrieve a registration after restarting the app. Sending registration again creates another source, and dependent GET requests use the latest registration response.

### API contract

| Method | Endpoint | Success |
| --- | --- | --- |
| POST | `/api/v1/tenants/{tenantId}/sources` | 201 with source body and Location header |
| GET | `/api/v1/tenants/{tenantId}/sources/{sourceId}` | 200 with source body |
| GET | `/api/v1/tenants/{tenantId}/sources` | 200 with a JSON array for an existing tenant, including `[]` when empty. Unknown tenants return 404. |

Try the API after starting the application:

```powershell
$baseUrl = 'http://127.0.0.1:8081/api/v1/tenants/T-001/sources'
$source = Invoke-RestMethod -Method Post -Uri $baseUrl -ContentType 'application/json' -Body '{"name":"Primary CRM","type":"REST"}'
$source
Invoke-RestMethod -Uri "$baseUrl/$($source.id)"
Invoke-RestMethod -Uri $baseUrl
```

Types are `REST` and `WEBHOOK` (case sensitive). Every registration receives a generated UUID and `REGISTERED` status. Invalid request bodies and identifiers return HTTP 400. Registration requires an existing tenant and returns HTTP 404 for an unknown one. Looking up a missing source or a source belonging to another tenant also returns HTTP 404. Errors use Problem Details JSON. Duplicate names are allowed, and each POST creates a new registration.

`SourceService` delegates persistence to `SourceRepository`. The JDBC implementation stores registrations in PostgreSQL and scopes source lookups and lists by tenant. The service sorts list responses by UUID.

This API is for local development only. The tenant ID in the URL is caller-controlled. Authenticated membership and permissions belong to the security milestone.
