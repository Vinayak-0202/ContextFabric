# ContextFabric — Project Journal

**Last updated:** 2026-12-11

**Current milestone:** M3b — PostgreSQL-backed event processing and lease recovery.

This is the living project record. Keep it at `docs/PROJECT_JOURNAL.md` in the repository and update it in the same commit as each completed milestone. Keep mentorship instructions in `AGENTS.md`. Do not store credentials, tokens, real customer data, or personal information here.

## 1. Product and business domain

ContextFabric is a multi-tenant platform that ingests data from external business systems, retains original records and provenance, normalizes data, resolves cross-source identities, and exposes useful tenant-scoped context through APIs.

Example: a retailer registers its CRM, order system and support platform. ContextFabric can eventually combine a customer's profile, orders and tickets into one view without exposing another retailer's information.

| Term | Meaning |
|---|---|
| Tenant | Organization or workspace that owns an isolated set of data and configuration; not an individual end customer. |
| User / membership | Person or service identity authorized to act in a tenant; authentication and authorization are pending. |
| Source | Tenant-owned registered external system/integration instance (e.g. primary CRM). |
| Connector | Code or adapter that retrieves or accepts data from a source. One connector implementation can serve many registered sources. |
| Raw record/event | Original payload received from a source; record identity and delivery-event identity are distinct. |
| Canonical entity | Normalized internal customer, order or ticket, potentially linked to records from multiple sources within the same tenant. |
| Context | Aggregated, permission-aware entity data, history, provenance and freshness. |

Relationships: tenant 1:N sources; source 1:N raw records/events; tenant 1:N canonical entities. Source identity mappings link external records to canonical entities within the same tenant. A user's authenticated membership, not a path parameter, determines authorized tenant access.

Source type currently means REST (pull) or WEBHOOK (push), and REGISTERED means metadata was recorded, not that a connection was verified or data ingested.

## 2. Architecture and technology

Target MVP: Java 21, Spring Boot, Maven, PostgreSQL, Flyway, Docker Compose; automated tests and Testcontainers; AWS deployment later. Actual Spring Boot version must be checked in the repository pom.xml. Begin with a modular monolith; Kafka, Redis, Debezium and separate services are deferred until justified.

Target flow: external sources -> connectors/webhooks -> durable raw ingestion -> normalization and identity resolution -> canonical context store -> tenant-scoped context API. Source registration is control-plane metadata; ingestion is the data plane.

## 3. Learning and implementation history

Status labels: **Reviewed** = source inspected; **Demonstrated** = user supplied output; **Covered** = lesson/experiment discussed or self-reported; **Pending** = not verified or not yet implemented. None of these imply a production-readiness certification.

| Day | Topic / work | Evidence / status |
|---|---|---|
| 1 | Project orientation; Java/Maven/Git/Docker setup; event vs entity identity | Docker hello-world demonstrated; initial architecture discussed |
| 2 | JVM, equality, hashing, HashSet deduplication | Basic duplicate detection demonstrated |
| 3 | Concurrency, atomic composite key, CountDownLatch | 100 submissions: 1 accepted, 99 duplicates demonstrated in subsequent assignment |
| 4 | AQS/CAS, ConcurrentHashMap, executor pools | 10 reusable workers, 100 submissions, 1 accepted / 99 duplicates demonstrated |
| 5 | Bounded queues, backpressure, ingestion engine V1 | 5 scenarios demonstrated; burst of 100 processed 13, rejected 87 |
| 6 | Locks, semaphores, deadlocks, in-memory retry state V2 | State store and engine reviewed; deterministic retry and concurrent-claim output not independently verified |
| 7 | CompletableFuture, virtual threads, connector framework | All-source 9 events / 1218 ms; partial failure 7 / 1203 ms; timeout 5 / 2008 ms demonstrated. Virtual-thread integration verification pending |
| 8 | DNS/TCP/HTTP/TLS, Java HttpClient | HTTP 200, 503, timeout, malformed JSON 200 demonstrated |
| 9–10 | Spring Boot setup and source registration | User reports project created; eight source classes reviewed. Build, health endpoint and automated tests not supplied |
| 10 | Business domain; tenant registry and PostgreSQL persistence | Quiz 8/8; all ten assignment tasks marked complete by learner; database/test outputs not supplied |
| 11 | JDBC repository review; connection pooling, MVCC, indexes and transaction boundaries | Four source files reviewed; tenant onboarding and persistence verification assigned |

## 4. Implementation history (source reviews, 2026-12-09 to 2026-12-10)

### Day 10 baseline

Package `com.contextfabric.source`: `SourceController`, `SourceService`, `RegisterSourceRequest`, `SourceResponse`, `SourceType`, `SourceStatus`, `SourceExceptionHandler`, `SourceNotFoundException`.

API base: `/api/v1/tenants/{tenantId}/sources`.
- POST registers source with UUID, tenant string, name, type and REGISTERED status; HTTP 201 + Location.
- GET `/{sourceId}` checks tenant ownership and returns 404 if missing/mismatched.
- GET lists tenant sources, sorted by UUID.
- Request validates nonblank name and nonnull type. Custom not-found errors use ProblemDetail.
- Service currently uses ConcurrentHashMap<UUID, SourceResponse>. No persistence, actual tenant registry, auth, connector configuration or automatic ingestion.

Review backlog: separate storage/domain model from API DTO; bound name and tenant ID length; verify MVC validation/errors with tests; enforce tenant existence; add scoped database queries and pagination later; decide registration idempotency and duplicate-name policy; never rely on path tenant ID for authorization.

### Day 11 update

`Source`, `JdbcSourceRepository`, updated `SourceService` and `SourceController` inspected. Service now injects `SourceRepository`; JDBC insert uses bound parameters; reusable RowMapper maps UUID and enums; reads filter by tenant in SQL. Controller limits tenant ID to 64 characters. SQLSTATE 23503 is translated to TenantNotFoundException on insert (assumes tenant FK is the only relevant FK). Actual migration, exception mapping, repository interface, pom.xml and test output not supplied.

Open findings:
- Unknown tenant list returns empty rather than required 404: add tenant existence lookup through tenant module.
- Repository ORDER BY id and Java UUID sorting are redundant and can yield different order; keep ordering in SQL.
- Match source name limit to schema; verify invalid input and missing tenant ProblemDetail mapping.
- Scope FK translation to the actual constraint when additional FKs exist; preserve unknown integrity failures.
- `save` is insert-only; consider naming it `insert` and asserting one affected row. Registration is not idempotent.
- Add real PostgreSQL integration evidence; no authenticated isolation yet.

## 5. Decision register

| ID | Status | Decision / rationale / trade-off |
|---|---|---|
| D001 | Agreed direction | Modular monolith first; simpler deployment and transaction boundaries. Revisit with measured scaling, failure or team boundaries. |
| D002 | Agreed direction | Java 21 / Spring Boot / PostgreSQL; build foundations before distributed infrastructure. |
| D003 | Agreed direction | Raw payload retention before normalization, with provenance and privacy/retention controls. Supports replay and debugging; storage costs increase. |
| D004 | Agreed direction | Event uniqueness scoped by tenant + source + external event ID where the source supplies stable unique event IDs. Not the same as customer identity. |
| D005 | Demonstrated in prototype | Bound pending work and explicitly reject overload; do not silently discard business events. Durable intake required before acknowledging production events. |
| D006 | Demonstrated in prototype | Track PROCESSING / COMPLETED / FAILED separately from event registration. In-memory state is not durable or exactly-once. |
| D007 | Implemented in API | Tenant-scoped resource paths and lookup, UUID source IDs, request/response records, 201 Location, 404 ProblemDetail. This is data scoping, not authorization. |
| D008 | Implemented in archive | Shared PostgreSQL schema with tenant_id columns, foreign key from sources to tenants, and tenant-scoped queries. Separate schemas/databases are alternatives for stronger isolation. |
| D009 | Implemented in archive | Retain existing string tenant IDs for compatibility; bound to 64 characters, use UUID source IDs. No implicit tenant creation on source POST. Local test tenants seeded explicitly. |
| D010 | Implemented in archive | Start with Spring JdbcClient and explicit SQL before ORM/JPA; learn SQL, constraints and mapping directly. Flyway owns versioned migrations; do not edit applied migrations. |
| D011 | Proposed M2 | Source names not unique by default; no business requirement yet. Optional idempotency keys or unique naming policy require a separate decision. |
| D012 | Implemented in archive | Local PostgreSQL 17 Docker image with named volume and loopback-only port binding; credentials via environment variables. Not a production configuration. |

| D013 | Implemented and verified | Tenant onboarding is an explicit control-plane operation, not a side effect of source creation. Generate opaque string UUID tenant IDs server-side (existing VARCHAR(64) compatible); retain seeded T-001/T-002 fixtures. Tenant names need not be unique. |
| D014 | Implemented in submitted code | Parameterized JdbcClient SQL, domain Source separate from response DTO, tenant-scoped reads; insert relies on FK for existence. SQLSTATE 23503 mapping is temporary until constraint-specific handling is verified. |
| D015 | Proposed Day 11 | Keep transaction boundaries at service use-case level, not every repository call; use DB constraints and atomic writes rather than JVM locks for cross-instance consistency. Avoid external HTTP inside database transactions. |
| D016 | Proposed Day 11 | SQL owns deterministic source ordering. Evaluate (tenant_id, id) index using EXPLAIN ANALYZE before migration; no redundant index by default. |

## 6. Milestones and acceptance criteria

- [x] M0: Plain Java learning prototypes and HTTP experiments (reported output/review as above).
- [x] M1 implementation: Spring source registration controller/service/DTOs and error handler submitted and reviewed.
- [x] M1 API verification: archived Surefire reports and inspected tests cover HTTP status/Location, invalid name/type, unknown ID and wrong-tenant tests. Manual health endpoint output not supplied.
- [x] M2a schema and integration verification: V1, Compose and JDBC configuration inspected; archived PostgreSQL Testcontainers reports pass. Manual SQL/MVCC/EXPLAIN outputs remain unverified.
- [x] M2b implementation: JDBC source repository, scoped queries, domain/DTO separation reviewed.
- [x] M2b tenant onboarding: explicit tenant POST/GET and HTTP 404 mapping.
- [x] M2b acceptance: unknown tenants return 404 when listing sources, and existing registrations survive application restart.
- [ ] M2b follow-up: consolidate source-list ordering while preserving the API's UUID sort order.
- [x] M2c: PostgreSQL integration tests on Testcontainers cover tenant isolation, concurrent registration, and rollback.
- [ ] M2c follow-up: review transaction boundaries, indexes, and connection pool behavior.
- [x] M3: Durable raw ingestion, JSONB, source event identity, idempotent acceptance and processing recovery.
- [ ] M4: REST/webhook connector configuration, secret references, safe outbound HTTP and retries/checkpoints; no unrestricted user-provided URLs before SSRF protection.
- [ ] M5: Canonical data model, normalization, identity mappings, provenance, entity context API.
- [ ] M6: Authenticated tenant membership and authorization, audit, observability, operational hardening and load tests (required before exposing to untrusted clients).
- [ ] M7: CI/CD, AWS deployment, scaling measurements and justified distributed enhancements.

## 7. Risks and open questions

- Authentication/authorization absent: local development only; database foreign keys do not authorize a caller.
- A worker can process the same event again after a lease expires. Business side effects will need idempotency before a real processor is introduced.
- Retry processing can repeat side effects; transactional boundaries and attempt ownership needed.
- Connector timeout can include queue time and not cancel active work. Propagate actual network timeouts; handle rejected ingestion submissions.
- Define tenant onboarding, source credential handling, name uniqueness, source configuration and lifecycle as requirements become concrete.
- Source registration tests, current pom.xml, and full GitHub state not independently verified in this review.

## 8. Day 11 lab and next assignment

1. Inspect schema and migrations in the actual DB; run two-session READ COMMITTED and REPEATABLE READ labs using a dedicated test tenant; rollback or clean up test data. Observe write locks and WAL/MVCC concepts.
2. Run EXPLAIN (ANALYZE, BUFFERS) on tenant-scoped source list in a disposable DB. Compare tenant-only and (tenant_id, id) indexes with representative test data; add a new migration only if justified.
3. Create tenant module with Tenant, CreateTenantRequest, TenantResponse, TenantRepository, JdbcTenantRepository, TenantService, TenantController. POST /api/v1/tenants generates a string UUID; GET /api/v1/tenants/{tenantId} retrieves it. Local-only admin-style operations; no public auth yet.
4. Use tenant existence check for source list; existing empty tenant -> 200 [], unknown -> 404. Keep source FK authoritative for insertion. Ensure tenant-not-found and cross-tenant source get return 404; invalid request -> 400.
5. Prove transaction rollback with a separate Spring-managed lab service: insert two rows in one transaction, deliberately throw unchecked exception, verify neither exists from another connection. Without transactional boundary, first statement can commit.
6. Add PostgreSQL Testcontainers integration tests using actual Boot-managed compatible dependencies, Flyway migrations and unique test fixtures. Verify tenant creation, source registration/retrieval/listing, missing tenant, wrong-tenant get, invalid input, concurrent creation and rollback. Do not use development DB for destructive tests.
7. Run Maven verify; provide pom.xml, migration(s), tenant module, updated source service/handler and test results. Next milestone: durable raw ingestion, composite event identity, idempotent insert and transactional processing.

## 9. Update convention

At each milestone add: date/day, what changed, evidence (test command/output or commit/PR), decisions and rationale, failures/trade-offs, next steps. Mark verified results separately from self-reported completion. Preserve decision history; supersede rather than silently rewrite important decisions. Keep the journal concise and never include secrets.

## 2026-12-11 — Tenant onboarding

- Implemented local tenant creation and lookup using the existing Flyway schema. New IDs are UUID strings, and lookup also accepts existing string IDs. The tenant and source APIs share the same tenant-not-found exception and HTTP mapping.
- Ran `mvn -B -ntp -Duser.timezone=UTC verify` against a temporary PostgreSQL database. All 29 tests passed, including 7 tenant API cases covering creation, lookup, validation, legacy IDs, and source registration for a newly created tenant.
- Interview question: If PostgreSQL commits a tenant insert but the client times out before receiving the response, how could the client safely retry the request?

## 2026-12-11 — Tenant onboarding acceptance

- Added `requests/tenants.http` with chained requests for tenant creation, lookup, validation, source registration, cross-tenant isolation, and restart verification.
- Verified 31 Maven tests against a temporary PostgreSQL database. The suite checked 200 concurrent source registrations across two tenants and confirmed that a failed second insert rolled back the first.
- Started two successive application processes against the same test database and retrieved the original tenant and source from the second process.

## 2026-12-11 — PostgreSQL integration tests with Testcontainers

- Spring Boot 4.2.0 manages Testcontainers 2.0.5. The test configuration uses a PostgreSQL 17 container bean with `@ServiceConnection` to supply both JDBC and Flyway connection details.
- Ran `mvn -B -ntp verify` with local database settings and credentials unset. All 31 tests passed. Flyway applied V1 to both test database instances, and a test confirmed that the application's DataSource uses its assigned container URL.


## 2026-12-11 — Day 12: durable event acceptance

### M2 review and evidence

- Inspected the full uploaded ContextFabric.zip, including production source, V1 migration, pom.xml, Compose, test source, archived Surefire XML and this journal. Java 21, Spring Boot 4.2.0, JdbcClient, Flyway, PostgreSQL 17, HikariCP and Testcontainers are present.
- Five archived test suites report 31 tests, 0 failures, 0 errors, 0 skipped: application connectivity 1, JDBC source repository 1, source API 19, source service 3, tenant API 7. This is prior-run evidence, not an independent rerun; Maven/Docker are unavailable in the review environment.
- SourceServiceTests submits 200 concurrent source registrations across two tenants (100 each), checks ownership, and tests rollback using TransactionTemplate. TenantApiTests covers generated UUID string IDs, legacy string lookup, input validation, missing tenants, Location and subsequent source creation. Existing source list now checks tenant existence; the shared tenant exception maps to 404. Source request name limit is 120.
- Day 11 quiz: 10/10 from observed submitted answers. Manual MVCC, EXPLAIN and restart commands were not independently rerun; restart success is journal-reported.
- Remaining: double sorting of source IDs, generic SQLSTATE 23503 translation, unbounded source list, tenant/source registration retries and authentication/authorization. The archive included .env and .git/build output; exclude these when sharing archives, never commit secrets. No credential contents recorded here.

### M3a decisions

| ID | Decision | Rationale / trade-off |
|---|---|---|
| D017 | Persist raw events before acknowledging; keep worker processing out of this milestone | Avoid losing accepted events on JVM restart; ingestion success is distinct from processing success. |
| D018 | Use `raw_events` with UUID internal ID, string tenant ID, UUID source ID, external event ID, event type, JSONB payload, RECEIVED status and received_at | Envelope is relational; heterogeneous payload is flexible. JSONB preserves parsed content, not exact wire bytes. |
| D019 | Unique `(tenant_id, source_id, external_event_id)`; composite FK `(tenant_id, source_id)` -> `sources(tenant_id, id)` | Atomic cross-instance deduplication and ownership integrity. Add referenced unique constraint in V2; never edit applied V1. |
| D020 | `INSERT ... ON CONFLICT ON CONSTRAINT uq_raw_events_identity DO NOTHING RETURNING ...`; separate SELECT if conflict under READ COMMITTED | The unique constraint resolves simultaneous inserts. The duplicate path compares the event type and parsed JSON values, ignoring object key order and numeric scale while preserving array order. Equivalent content returns the same receipt with 200. Changed content returns 409. |
| D021 | Local-only API POST `/api/v1/tenants/{tenantId}/sources/{sourceId}/events` and GET `.../events/{eventId}` | 201 + Location on new committed event; duplicate 200; unknown or mismatched source 404; invalid input 400. GET returns receipt metadata, not payload. No real webhook/auth yet. |
| D022 | Use existing Boot 4 Jackson 3 (`tools.jackson.databind.JsonNode`), JdbcClient bound parameters and PostgreSQL CAST to jsonb | Avoid unnecessary dependencies and string-built SQL; require object payload, cap metadata lengths, handle invalid inputs. Resource-size limits, exact wire retention and credential/signature validation are future hardening. |

### Day 12 implementation and acceptance

- [x] Reuse V2__create_raw_events.sql for the composite source key, composite FK, unique event key, JSONB object constraint, metadata and RECEIVED status.
- [x] Build `com.contextfabric.ingestion` with request validation, a tenant-scoped receipt lookup, and a database-only ingestion transaction. Reuse `SourceService.get` to validate the source.
- [x] Verify JSONB extraction and containment with `->`, `->>` and `@>` on a synthetic event submitted through the API.
- [ ] Demonstrate unique constraint and ON CONFLICT behavior in two psql sessions.
- [x] Cover new events, identical and semantically equivalent retries, payload and type conflicts, identity scoping, validation, and direct FK violations in PostgreSQL integration tests.
- [x] Submit 100 identical requests concurrently outside any surrounding test transaction and assert one created response, 99 replays, one receipt and one stored row.
- [x] Restart the packaged application against the same PostgreSQL database and verify that GET and an identical POST both return the original receipt.
- [x] Run Maven `verify` against PostgreSQL 17. All 47 tests passed, including 16 ingestion cases.

### Review exercise

Use two PostgreSQL sessions to reproduce an identical retry. Hold the first insert open, start the second insert, then commit the first transaction and inspect what the second statement returns. Explain why a SELECT issued afterward can see the winning row under READ COMMITTED. Repeat with a rollback and predict which submission creates the receipt.

References: https://www.postgresql.org/docs/17/sql-insert.html ; https://www.postgresql.org/docs/17/datatype-json.html ; https://www.postgresql.org/docs/17/transaction-iso.html ; https://www.postgresql.org/docs/17/ddl-constraints.html ; https://docs.spring.io/spring-boot/reference/features/json.html .

## 2026-12-13 — M3b event processing

- Moved the existing V3 lifecycle migration into Flyway's migration directory. The ready-event index supports ordering by availability, arrival and event ID. The expired-lease index supports bounded recovery.
- The worker claims and increments an attempt in one SQL statement. It calls the processor after the claim commits. Completion and failure updates require the matching attempt number and a live lease.
- The scheduler waits one second between polls when explicitly enabled. It recovers up to 50 expired leases per poll and handles one ready event. Claims last 30 seconds. Failures and expirations wait 5 seconds after attempt one and 10 seconds after attempt two, then move to `DEAD_LETTER` on attempt three.
- Ingestion retries and receipt lookups return current status. The event ID, external event ID, event type and original receipt timestamp stay stable.
- Maven `verify` passed all 59 tests against PostgreSQL 17. The coverage includes lock skipping, claim rollback, stale attempts and a simulated database error while recording completion.
- Verified the packaged application against a database upgraded from V2. The scheduler completed a pre-upgrade event and preserved its receipt identity on POST retry. It also recovered an expired first attempt into `RETRY_WAIT` and completed it on attempt two.

### Review exercise

Hold the first ready row locked in one session and claim work in another. Explain why the second worker can claim the next row and what happens if the first session rolls back. Then trace a crash after a processor performs a side effect and before it records completion. Which writes would you make idempotent in a real processor?
