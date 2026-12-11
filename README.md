# ContextFabric

A reliable, real-time, multi-tenant data ingestion, processing and context delivery platform. We begin with a single Spring Boot application and evolve the architecture as requirements emerge.

## Requirements

- JDK 21
- Docker with Docker Compose for local PostgreSQL
- Internet access on the first build to download Maven and dependencies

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
.\mvnw.cmd verify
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

## Starting structure

- `pom.xml`: Spring Boot 4.2.0, Java 21, dependencies and build configuration.
- `src/main/java/com/contextfabric/ContextFabricApplication.java`: application entry point and component scan root.
- `src/main/resources/application.properties`: application configuration.
- `src/test/java/com/contextfabric/ContextFabricApplicationTests.java`: application context startup smoke test.
- `learning/PROGRESS.md`: project milestones and learning checkpoints.

Web MVC provides request routing and embedded Tomcat. Validation checks incoming registration requests through `@Valid` and Jakarta constraints. Actuator provides health diagnostics. The test starters supply JUnit and MVC testing support.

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
| GET | `/api/v1/tenants/{tenantId}/sources` | 200 with a JSON array; `[]` when empty |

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
