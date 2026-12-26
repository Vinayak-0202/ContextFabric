# ContextFabric — Project Journal

**Last updated:** 2026-12-26

**Current milestone:** M8c durable, bounded multi-page reconciliation reviewed and accepted for learning. M8d automatic reconciliation with worker leases and retry scheduling implemented and verified locally (Day 26).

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

## 2026-12-13 — Day 14: normalization and transactional processing

### M3b review evidence

- Inspected ContextFabric(2).zip production code, V3, POM, application properties, processing tests and eight archived Surefire XML reports. The reports total 59 tests, 0 failures, 0 errors, 0 skipped: application 1, ingestion 17, worker 4, work repository 7, source repository 1, source API 19, source service 3, tenant API 7. Prior-run evidence only; no independent Maven/Docker rerun or quiz score verified today.
- `ProcessingScheduler.poll()` recovers at most 50 expired leases, then invokes `EventWorker.runOnce()` for one event; fixed delay 1000 ms after the entire invocation. `@EnableScheduling` is present. `contextfabric.processing.enabled=true` is currently the default in application.properties; no explicit scheduler-disable override was found in submitted test sources or Surefire system properties. Set default false and enable explicitly for manual runs; verify tests cannot race the scheduler.
- `JdbcEventWorkRepository` claims through one CTE UPDATE RETURNING with SKIP LOCKED; attempt_count increments, lease is 30 seconds; completion/failure fence by id, status, attempt and live lease. Recovery is bounded and uses the same failure transition. `RetryPolicy` has 3 total attempts and linear delay 5 * attempt_count seconds (5, 10, terminal on 3). This supersedes the earlier illustrative 2/4-second policy.
- Worker calls synthetic no-op processor outside claim transaction and marks completion separately; its completion-write-failure test verifies that the claim remains recoverable. Real side effects must be atomic with fenced completion. Tests cover competing claim rollback, expired leases, stale attempts, dead-letter, safe error codes and receipt lifecycle. The 100 distinct events / eight workers test is not present; add it. Manual packaged upgrade and recovery success is journal-reported, not rerun here.
- Archive still contains .env, .git and build output. Do not share secrets or repository metadata; no credential values inspected or recorded here.
- M3b accepted for learning, not production readiness. Older quiz scores in historical journal are retained as historical entries, not independently verified in this review.

### Decisions — implemented M3b and proposed M5a

| ID | Status | Decision and rationale |
|---|---|---|
| D023 | Implemented | PostgreSQL-backed queue with V3 state, available_at, attempt_count, lease_until, completed_at and partial indexes; one atomic claim per worker call. |
| D024 | Implemented | Attempt count is a monotonic ownership token; completion/failure require PROCESSING, matching attempt and live lease. Recovery uses bounded SKIP LOCKED batches. |
| D025 | Implemented | Three attempts, 30-second leases, linear 5/10-second retry delays, allowlisted error codes. |
| D026 | Implemented | One fixed-delay poll per instance, recovery up to 50 and processing one event per poll. Scheduling is disabled by default and in manual-worker tests. |
| D027 | Implemented | Receipt identity/timestamp stable, status mutable on GET and equivalent POST retry. |
| D028 | Implemented | Commit the claim before the short database transaction that writes the customer and conditionally completes the event. An expired lease or superseded attempt rolls back the customer write. |
| D029 | Implemented | Normalize full CRM snapshots from `customer.created` and `customer.updated`. Customer identity is `(tenant_id, source_id, external_customer_id)`, with a stable internal UUID. |
| D030 | Implemented | Require a positive `sourceVersion` per source customer. PostgreSQL applies only newer snapshots. Older versions and identical equal versions complete as no-ops. Conflicting equal versions fail processing. |
| D031 | Implemented | Store the last applied event ID and source version. A composite foreign key ties the reference to the same tenant and source. |
| D032 | Implemented | The worker records known validation failures after rollback. Stale claims and unresolved database or commit errors leave the attempt to lease recovery. Permanent failure classification is deferred. |
| D033 | Optional | Add a source-scoped customer GET by internal UUID for local verification. |

### Day 14 assignment / acceptance

- [x] Disable scheduling by default and explicitly in tests that exercise ingestion, the manual worker, or the claim repository. All 17 ingestion API tests passed with `CONTEXTFABRIC_PROCESSING_ENABLED=true` in the shell.
- [x] Add `V4__create_customers.sql` with source-scoped identity, a positive version constraint, and a tenant/source-scoped event reference.
- [x] Validate the four snapshot fields and support `customer.created` and `customer.updated`.
- [x] Apply only newer snapshots with a conditional upsert. Preserve UUID and provenance on no-op.
- [x] Run customer writes and fenced completion in one transaction. Roll back on stale ownership and record known business failures after rollback.
- [x] Verify projections, equal-version conflicts, tenant and source scoping, concurrent versions, and rollback on processor failure, stale ownership, and a PostgreSQL error during completion.
- [x] Verify that eight workers complete 100 distinct events on their first attempts.
- [x] Verify that the enabled scheduler moves a newly ingested event to `COMPLETED` and writes its customer with matching provenance. The scheduler smoke test passed separately against PostgreSQL 17.
- [x] Maven `verify` passed 97 tests against PostgreSQL 17 with zero failures, errors, or skips.
- [x] Update HTTP and Postman fixtures with a valid `sourceVersion`. Existing `COMPLETED` events remain complete under the existing lifecycle.
- [ ] Next: identity mappings, cross-source matching with explicit evidence, provenance/history and unified context. Orders/tickets, connectors, Kafka/outbox/CDC and public security remain later milestones.

References: https://www.postgresql.org/docs/17/sql-insert.html ; https://docs.spring.io/spring-framework/reference/data-access/transaction/declarative/annotations.html .

### Day 14 review exercise

Trace a worker that inserts a customer and then finds that its attempt has expired. Explain which connection can see the uncommitted customer, when PostgreSQL discards the write, and how the next attempt can safely process the same event. Then explain why two workers applying versions 1 and 2 need a database version check even if both first read the same customer version.


## 2026-12-14 — Day 15: cross-source identity resolution

### M5a review and evidence

- Inspected `ContextFabric(3).zip`: customer and processing modules, V4, ingestion code, configuration, test sources, eleven Surefire XML reports and the latest journal. Reports total **98 tests, 0 failures, 0 errors, 0 skipped**: application connectivity 1; tenant API 7; source API 19; source service 3; source repository 1; ingestion API 17; normalizer 23; projection 12; worker 7; work repository 7; scheduler 1. The journal reports 97 in Maven verify plus a separately executed scheduler smoke test. Archived prior-run evidence, not a fresh Maven/Docker execution. Day 14 assessment: 8/8 from submitted UI answers; ten tasks marked complete.
- `CustomerEventProcessor` supports `customer.created` and `customer.updated` only. `CustomerNormalizer` requires nonblank strings within character-count limits, a positive integral signed-64-bit source version, and produces `CustomerSnapshot`. JDBC upsert uses affected-row count, locks the conflicting row within the processing transaction, applies newer versions, and handles zero rows by reading the current snapshot. Equal conflicting content raises `InvalidCustomerEventException`; lower/equal identical snapshots preserve provenance and UUID.
- `EventWorker.runOnce()` claims and commits one row, then calls `TransactionalEventProcessingService.processAndComplete()` in a separate READ COMMITTED transaction. Customer write and fenced completion commit together. Known business failure rolls back before `markFailed`; stale ownership does not mark another attempt failed; data access/transaction errors leave unresolved claims for lease recovery. Tests demonstrate rollback of insert and update, including real PostgreSQL division-by-zero after the completion update, and committed claim visibility via REQUIRES_NEW.
- Scheduling default now false; manually driven processing tests explicitly disable it. A dedicated enabled scheduler test verifies a customer projection and receipt identity. Eight workers / 100 distinct events and concurrent versions 1 and 2 are now covered. Retain the actual 30-second lease and 3 attempts with linear 5/10-second backoff.
- M5a accepted for learning. No source-scoped customer retrieval API or cross-source identity map exists yet. No authentication; loopback-only. Archive still contains `.env`, `.git` and build artifacts; do not share them. Credential values were not inspected.

### Remaining review findings

- Invalid customer payloads, unsupported types and equal-version conflicts use all three attempts although usually permanent. Later classify permanent and transient failures, add safe diagnostic codes; do not silently accept unsupported types. Unexpected runtime errors outside the known catch types can escape the poll; the lease permits recovery.
- Version-contract edge case to test: ingestion treats numerically equivalent JSON numbers as duplicate content, while normalizer requires an integral JSON node. `sourceVersion: 1.0` vs `1` may be deduplicated yet have different validity after JSONB round-trip. Decide whether to accept mathematically integral numbers or validate the strict contract before receipt for recognized types; add an integration test. Do not change behavior silently.
- `CustomerRepository.applySnapshot` relies on an enclosing transaction for the no-op comparison under the upsert row lock; keep this contract explicit (consider MANDATORY propagation or a test). No email ownership verification; do not match identities on email alone. Existing synthetic COMPLETED events are not retroactively projected.
- Carry forward unresolved resource limits, SQLSTATE constraint-specific mapping, source list ordering/pagination, registration idempotency, manual psql labs, operational metrics, security and replay.

### M5b decisions

| ID | Status | Decision and rationale |
|---|---|---|
| D034 | Implemented | `customers` holds each source's current snapshot with a stable UUID, version, and last event ID. `canonical_customers` holds tenant-scoped identity groups. |
| D035 | Implemented | A source projection belongs to at most one group. V5 uses the mapping primary key to enforce cardinality and composite foreign keys to enforce tenant ownership of both references. |
| D036 | Implemented | Each explicit link stores a non-sensitive evidence reference with the `MANUAL_CONFIRMED` marker. |
| D037 | Implemented | Create and link transactions lock the source projection before checking membership. Create commits the group and first mapping together. A repeat returns the original result, and linking to a different group returns `409`. |
| D038 | Implemented | One tenant-scoped join returns current source snapshots ordered by source and customer UUID. Each projection includes its version, last event ID, update time, and link time. |
| D039 | Implemented | Local source projection GET and canonical create, link, and GET use `400` for invalid input, `404` for absent or wrong-tenant records, and `409` for conflicting membership. |

### Day 15 implementation and acceptance

- [x] Use V5 for canonical customers and identity mappings, with tenant-scoped foreign keys and a context lookup index.
- [x] Add source projection GET `/api/v1/tenants/{tenantId}/sources/{sourceId}/customers/{customerId}` with internal customer UUID and scoped lookup.
- [x] Implement the `identity` module, JDBC repository, validated requests, and problem responses.
- [x] POST `/api/v1/tenants/{tenantId}/canonical-customers` creates the first mapping and returns `201` with a `Location`. A repeated create returns the existing group with `200`.
- [x] PUT `/api/v1/tenants/{tenantId}/canonical-customers/{canonicalId}/identities/{sourceCustomerId}` returns `201` for a first link, `200` for a retry with the original evidence, and `409` for a conflicting group.
- [x] GET `/api/v1/tenants/{tenantId}/canonical-customers/{canonicalId}` returns current linked projections and their provenance.
- [x] Verify explicit linking of CRM `CUS-101` and commerce `BUY-501`, with a separate tenant and an update that preserves membership and refreshes context.
- [x] Verify retries, competing links, concurrent creation, rollback, tenant isolation, composite foreign keys, evidence validation, and deterministic context order. All 14 identity API tests passed against PostgreSQL 17.
- [x] Maven `verify` built the application and passed all 112 tests. Flyway applied V5 on fresh PostgreSQL 17 test databases.
- [ ] Verify the `sourceVersion` round-trip edge case from the M5a review before external use.

### Review exercise

Explain the difference between the raw event UUID, external customer ID, source-scoped customer UUID, and canonical UUID. Explain why a unique email constraint would be unsafe, why the composite FKs prevent cross-tenant links, and how two concurrent group creation requests avoid orphan canonical records. Source versions are comparable only within a source customer identity; CRM version 10 is not necessarily fresher than commerce version 3.

Next after M5b: orders/support ticket projections, reliable entity relationships and unified context; then real connectors, provenance/field precedence, safe reprocessing, security, observability and deployment. Kafka/outbox/CDC introduced when justified.

## 2026-12-15 — Day 16: orders, support tickets and unified business context

### M5b review and evidence

- Reviewed `ContextFabric(4).zip`, identity and customer query code, V5 migration, processing and ingestion code, test source, 12 Surefire XML reports, and the repository journal. Archived totals: **112 tests, 0 failures, 0 errors, 0 skipped** (31 platform/tenant/source, 17 ingestion, 35 normalizer/projection, 15 worker/repository/scheduler, 14 identity). The journal reports Maven verify passed 112 tests; no independent Maven/Docker execution. Day 15 quiz: 10/10 based on submitted UI state.
- `IdentityService.create` and `link` run READ COMMITTED transactions, lock the source projection before mapping lookup, preserve original evidence on repeat, and reject conflicting membership. V5 enforces tenant-scoped composite FKs and one mapping per source projection. `JdbcIdentityRepository.findContext` uses LEFT JOIN and result-set extraction; empty group differs from unknown group. `CustomerQueryService` scopes retrieval by tenant, source and customer UUID.
- API response supplied by user shows one canonical identity with BUY-501 at version 1 and CUS-101 at version 2. CRM link timestamp precedes the latest update; membership remains stable while name/email and provenance change. Source labels follow the lab scenario. No automated email matching or golden-record selection. M5b accepted for learning.
- Identity test `concurrentCreatesCommitOneGroupAndOneMapping` uses two competing requests, not 100. `competingLinksAcceptOneTargetAndRejectTheOther` verifies 201/409; rollback test injects a mapping failure after group insertion. New identity tests explicitly disable scheduler. Actual default in submitted properties is now true again; restore false and enable locally via environment. Archive includes `.env`, `.git` and build artifacts; avoid sharing them. No credential values inspected.
- Carry forward strict numeric `sourceVersion` vs semantic JSON equality edge case; source list double sorting and pagination; narrow FK exception mapping; resource limits; authenticated tenant authorization and evidence actor auditing; explicit replay, permanent failure classification, real connectors, observability. Identity list is unbounded; plan pagination. No public deployment yet.

### Current end-to-end flow

1. TenantController -> TenantService.create -> TenantRepository.insert: create tenant UUID string.
2. SourceController -> SourceService.register -> JdbcSourceRepository.save: registered source, tenant FK.
3. IngestionController -> IngestionService.ingest (READ COMMITTED) -> JdbcRawEventRepository.insertIfAbsent: commit raw JSONB with scoped event identity, 201 new / 200 equivalent / 409 conflicting. No normalization in HTTP thread.
4. ProcessingScheduler.poll (fixed delay 1s) -> recoverExpiredClaims (50) -> EventWorker.runOnce -> claimNext: atomic SKIP LOCKED claim, 30-second lease, max 3 attempts, linear 5/10-second backoff.
5. TransactionalEventProcessingService.processAndComplete -> CustomerEventProcessor -> CustomerNormalizer -> JdbcCustomerRepository.applySnapshot -> fenced markCompleted. Customer write and completion commit together. Failure rolls back; known business failure recorded separately, stale claim rejected, infrastructure uncertainty recovered by lease.
6. IdentityController.create/link -> IdentityService -> lock customer projection FOR UPDATE -> JdbcIdentityRepository: create group and mapping atomically, or link existing projection. Retain source records and evidence.
7. IdentityController.getContext -> IdentityService.getContext -> JdbcIdentityRepository.findContext: tenant-scoped left join reads latest snapshots, versions, last event IDs, update/link timestamps. No live provider requests.

### M6 implementation decisions

| ID | Status | Decision and rationale |
|---|---|---|
| D040 | Implemented | V6 gives each source-scoped order and support ticket a stable UUID, a version, full snapshot fields, and a composite last-event foreign key. External order and ticket IDs define their respective identities. |
| D041 | Implemented | Activity stores its related external customer ID within the same tenant and source. Read-time joins reveal previously unmatched activity when its source customer is linked. |
| D042 | Implemented | Full snapshots use strict JSON types, length limits, allowed statuses, and positive versions. Orders use nonnegative signed 64-bit minor units in INR or USD. |
| D043 | Implemented | One routing processor dispatches customer, order, and ticket events. Business validation failures use the worker's existing bounded retries through `InvalidBusinessEventException`. |
| D044 | Implemented | Guarded upserts retain UUIDs, apply newer versions, and compare equal versions while holding the row lock. Projection writes and fenced completion share one transaction. |
| D045 | Implemented | `GET /api/v1/tenants/{tenantId}/canonical-customers/{canonicalId}/context` reads linked identities, orders, and tickets in a read-only Repeatable Read transaction. The activity previews each return up to 20 rows ordered by update time and UUID, with a flag when an extra row exists. |
| D046 | Implemented | V6 indexes relationship lookups by tenant, source, and external customer ID. Full activity pagination and connector-specific relationships are future work. |

### Day 16 acceptance / assignment

- [ ] Restore scheduler opt-in default; keep manual-worker tests disabled, scheduler smoke test explicitly enabled.
- [x] Verified that the supplied V6 applies to a fresh PostgreSQL database with both projection tables, foreign keys, checks, and lookup indexes.
- [x] Implemented the four order and ticket event types, version-aware JDBC upserts, and the shared router and business exception.
- [x] Verified resolution after linking, wrong-source and wrong-tenant isolation, stale and equal versions, stable UUIDs, provenance, numeric validation through JSONB, and rollback after a stale claim.
- [x] Verified independent order and ticket counts, empty and missing groups, preview bounds and tie-breaking, and a consistent read when events commit between the queries.
- [x] Verified the live RetailCo context with the existing canonical customer, the Commerce order `ORD-501`, and the linked Support customer and ticket `SUP-201`. Both submitted receipts reached `COMPLETED`. The isolated integration tests exercised newer and older snapshots for both entities.
- [x] Maven verify passed all 132 tests against PostgreSQL Testcontainers, including 20 new tests for this milestone.

The local Flyway V6 checksum matched the orders-only prefix of the existing migration. Applied the missing ticket table and both indexes, then repaired V6's recorded checksum and validated all six migrations. The Commerce order used `ORDER-EVT-001` because `ORD-EVT-001` already identified the Commerce customer snapshot. [Flyway repair](https://documentation.red-gate.com/flyway/reference/commands/repair)

### Review exercise

Explain why order customer IDs are source-scoped; why unresolved relationships are not necessarily processing errors; why a join between two independent one-to-many collections multiplies rows; and why a short REPEATABLE READ read transaction matters for several context queries. Explain the transaction rollback when a worker loses its claim after writing an order. Next: real REST and webhook connectors, incremental sync/checkpoints, then security, observability, deployment and Kafka/outbox/CDC when justified.

Reference: https://www.postgresql.org/docs/17/applevel-consistency.html ; https://www.postgresql.org/docs/17/indexes-multicolumn.html .

## 2026-12-17 — Day 17 | Unified context review and first REST sync

M6 accepted for learning. Static review of ContextFabric(5).zip and the 22-request Shopify collection. Archived Surefire reports show 132 tests with zero failures, errors or skips. No fresh run in this review. The scheduler still defaults to true. Remove .env from shared archives. Keep the 100-submission identity concurrency exercise open until verified.

### Identity resolution

Manual membership links use customers.id. The activity join uses tenant, source and external customer ID. A completed order may remain invisible until a matching customer exists and is linked. Test request 19 again after request 20 with revised assertions for two identities, one order and zero tickets. No reprocessing required.

Start future resolution with tenant-local suggestions and recorded evidence. Never infer membership from name or email alone. Permit automation only for a trusted shared identifier under an explicit tenant rule. Recheck evidence and locks before applying a decision. Preserve manual decisions and record corrections. A wrong link can reveal another person's activity.

### M7a implementation decisions

| ID | Status | Decision |
| --- | --- | --- |
| D047 | Implemented | A manual call fetches one page from the configured mock CRM using a shared Java HTTP client. The fetch and validation run outside the page transaction. |
| D048 | Implemented | The adapter validates mapped requests and full customer snapshots. Ingestion uses stable provider change IDs. The independent worker handles projections. |
| D049 | Implemented | V7 stores an opaque cursor and revision per tenant, source and stream. The page writer inserts receipts and advances the revision together in a Read Committed transaction. |

### Assignment and evidence

- [x] Restored opt-in processing and verified the explicitly enabled scheduler smoke test.
- [x] Added a separate mock CRM, configurable HTTP client, event adapter, checkpoint repository and transactional page writer.
- [x] Verified `POST /api/v1/tenants/{tenantId}/sources/{sourceId}/sync/customer-changes` and its response counts. The [Postman lab](CRM_SYNC.md) includes the SQL checkpoints.
- [x] Tested duplicate delivery, malformed envelopes, timeout, rate limiting, 503, tenant and source isolation, and concurrent writers. A conflict on the second of three changes preserved the existing receipt, rolled back the first insert, skipped the third and retained the prior checkpoint.
- [x] Ran the eight Postman requests against an isolated PostgreSQL database and the standalone mock. Restarted the application after revision 1 at `cursor-002`. The next sync accepted one update at revision 2. The worker updated CUS-101 to version 2 and preserved the canonical link. The empty poll kept `cursor-003` at revision 3. All three receipts reached `COMPLETED`.
- [x] Maven verify passed 148 tests, including 16 connector integration tests, with zero failures, errors or skips.

Interview question — What happens when the process crashes after the database commits but before the HTTP caller receives a response? Explain how to distinguish retrying a page from requesting the next page.

## 2026-12-18 — M7b signed webhook connector

- [x] Added `POST /api/v1/tenants/{tenantId}/sources/{sourceId}/webhooks` for registered WEBHOOK sources. See the [local lab and mock sender](WEBHOOK.md).
- [x] Limited the incoming stream to 256 KiB, checked source ownership and verified HMAC-SHA256 over the timestamp and original bytes before parsing. The five-minute window limits replay. The source-scoped event ID makes retries safe within and beyond that window.
- [x] Validated the mapped ingestion request and reused the existing transaction, receipt lookup and worker. No new migration or queue was needed. The webhook key protects this route only. Keep the app on loopback pending application-wide access control.
- [x] Passed 18 PostgreSQL webhook tests covering clock boundaries, source isolation, tampering, concurrent delivery, conflicts and linked customer context. A separate live HTTP run verified the Java sender, an independently signed version 2 ticket update and the body limit on chunked requests.

- [x] `mvn verify` passed all 166 tests with zero failures, errors or skips.
- [x] Added the [Postman webhook walkthrough](WEBHOOK_POSTMAN.md) and [17-request collection](../requests/webhook.postman_collection.json). A Node harness ran the collection scripts with a simulated Local Vault against the application and an isolated PostgreSQL database. After three accepted events, unified context showed CONTACT-902 and one resolved SUP-501 at version 2.

Interview question — A sender times out after the database commits and retries ten minutes later. Which fields must it preserve, which must it regenerate, and how does the receiver prevent a second projection?

## 2026-12-18 — M7c durable connector scheduling

- [x] Added Flyway V8 and tenant-scoped GET and PUT operations for REST customer schedules. The [scheduler lab](CRM_SYNC.md#automatic-synchronization) shows how to enable the poller, set the interval and inspect persisted progress.
- [x] Claimed one due job per tick with a 30-second lease and `FOR UPDATE SKIP LOCKED`. The claim commits before HTTP. Manual and automatic syncs share the same checkpoint, fetch, adaptation and page writer.
- [x] Tested competing claims, skipping a locked job, reclaiming expired work and rejecting stale results. A PostgreSQL trigger expired the lease after the checkpoint update. The final ownership check rolled back the receipts, revision and job changes together.
- [x] Raced a manual sync against a scheduled fetch. The scheduled writer rolled back its distinct receipt and retried after one second without counting a provider failure. A conflicting event ID paused only the affected schedule.
- [x] Verified durable backoff, timeouts, 429 handling, empty pages and identity continuity. In a separate live restart exercise, the first page committed at revision 1. After a 503, the restarted app resumed from the same cursor, cleared the failure count and projected customer version 2 at revision 2.
- [x] Maven verify passed all 177 tests with zero failures, errors or skips. The suite includes 10 scheduling tests, 18 signed webhook integration tests and an independent HMAC-SHA256 known-answer test.

Interview question — Why check the lease twice if the completion transaction already holds the job row lock? Explain what happens if the writer waits on a duplicate receipt until after its lease expires.

## 2026-12-19 — Day 19 scheduler acceptance

- [x] Mapped all 22 checks to the [walkthrough](DAY19_SCHEDULER.md), [Postman requests](../requests/day19-scheduler.postman_collection.json), SQL and PostgreSQL Testcontainers cases.
- [x] Newman 6.2.2 passed 38 requests and 69 assertions in stages against the packaged app, Java mock CRM and disposable PostgreSQL 17 database. The primary source reached revision 3 at `cursor-003` with three receipts. The secondary source retained its original customer UUID and link time across the scheduled update.
- [x] Confirmed that 503, timeout and 429 failures preserved the checkpoint. Restarting the application against the same database resumed the schedule, and a successful retry cleared its errors. The 429 fixture used the 60-second fallback. Both jobs were disabled at the end.
- [x] Re-ran Maven verify with Java 21. All 177 tests passed with zero failures, errors or skips. The lease tests moved PostgreSQL timestamps to exercise expiry, fencing and rollback without waiting for a real lease to time out.

## Day 20 | M7d — Multi-stream REST connector dispatch

One registered REST source can now ingest customers and orders independently. The customer URLs, fixture, cursor and event IDs remain unchanged. Both streams use the existing V7 and V8 tables and event worker. All REST sources still use a single configured synthetic feed. Real account binding, credentials, provider capabilities and a shared event namespace remain prerequisites for production use and reconciliation.

| ID | Status | Decision |
| --- | --- | --- |
| D059 | Implemented | Use an allowlisted stream-handler registry (Spring-injected implementations keyed by unique stream name, reject duplicates at startup). Each handler fetches one validated page and returns mapped IngestEventRequest list, nextCursor, hasMore. Share HTTP transport/page envelope checks and use existing customer and order normalizers. |
| D060 | Implemented | Generalize existing endpoints POST /sync/{streamName}, PUT/GET /sync/{streamName}/schedule under tenant and source, preserving customer-changes URLs, return 400 on unsupported stream without HTTP or DB schedule/checkpoint writes, 404 unknown or other tenant; WEBHOOK source 400. Optional GET /sync/streams discovery. |
| D061 | Implemented | Thread explicit streamName through manual sync, job configuration/claim, runner and checkpoint. Query eligible jobs for registered supported streams instead of hard-coded customer filter; runner dispatches by claim.streamName. Preserve atomic lease checks, revision CAS, retries and one page per job per tick. Per-stream failures never pause another stream. |
| D062 | Implemented | Extend mock to serve independent order-changes pages containing source-global stable change IDs and order.created/order.updated full snapshots. Reuse OrderNormalizer, OrderEventProcessor, existing raw dedup and source-scoped projection relationship. Do not concatenate user-controlled stream path to URL; registry selects known endpoint. Do not reset existing customer checkpoints or rename legacy event IDs. Lab provider guarantees IDs unique across its streams, and future providers with per-stream IDs need deliberate stable namespace strategy before integration. |
| D063 | Implemented | Preserve existing single synthetic feed per REST source limitation explicitly. Use independent stream cursors and fixture failure controls. Before reconciliation configure tenant/source provider account and authorized secret refs; support pull + push from same account with stable source/object identity and appropriate rate-limit policy. Real account changes require explicit migration/reset of checkpoints and identity, never silently reuse one account's cursor for another. |

### Acceptance criteria

- [x] Generalize registry and service without duplicate connector pipeline; reject unsupported stream before accepting schedule or calling upstream.
- [x] Existing customer manual/schedule APIs and V7/V8 rows remain compatible; tests retain old event IDs and checkpoint behavior.
- [x] Add synthetic order stream, full snapshot validation using OrderNormalizer, stable source-global change IDs, and independent opaque cursors.
- [x] Schedule customer-changes every 30s and order-changes every 15s on ONE source; inspect two jobs and two checkpoints. Disabling one leaves the other enabled, and each pulls exactly its own dataset.
- [x] Return 503 for orders only; order cursor unchanged/backoff while customer progress continues. Retry order successfully; failure resets. Validate 429 parsing and defensive response size limits as follow-ups.
- [x] Integrated manual/scheduled race and expired-lease tests retain integrity per stream. Replay a page and show unchanged raw receipt count; detect conflicting source-global change ID rather than silently accepting another event. Keep tenant/source isolation. Test both streams as due work.
- [x] Project order before its customer; link canonical source customer later and verify order appears in context with same source ID/external customer ID. Update order version and retain projection UUID.
- [x] Run Maven verify and capture SQL/results/Postman examples. Document lab-only shared-account restriction; no secrets or private customer data.

### Verification on 2026-12-21

Maven verify passed all 184 tests with zero failures, errors or skips, including 33 connector sync tests with PostgreSQL 17. The tests cover order-only 503 recovery, independent leases, rejection of stale and mismatched owners, concurrent manual sync, cross-stream receipt conflicts and late customer linking.

Newman passed 16 requests and 16 assertions against the packaged application, standalone provider and an isolated PostgreSQL database. Customers reached `cursor-003` at a 30-second interval and orders reached `order-cursor-002` at a 15-second interval. Both checkpoints were at revision 2 with zero failures. The final requests paused both schedules. See the [lab guide and SQL](DAY20_MULTI_STREAM.md) and [Postman collection](../requests/day20-multi-stream.postman_collection.json).

Interview questions: Why is a source not a stream? Why should cursor/schedule keys include stream_name? What happens if two streams reuse provider event ID? How do a registry and strategy pattern avoid duplicated scheduling pipelines? Why must provider-wide 429 limits be coordinated separately from per-stream retries?

Next after M7d: source-specific provider account binding and safe reconciliation/recovery; then evidence-based identity resolution and golden records, security, operational hardening and deployment. Kafka/CDC only after demonstrated need; continue modular monolith.

## Day 21 | M7e — Provider account and credential management

| ID | Decision |
| --- | --- |
| D064 | V9 stores one immutable binding per tenant and source, with a globally unique provider/account pair. The source and connection commit together. Legacy jobs are paused and fenced, preserving their checkpoints. |
| D065 | Operators grant accounts, credential references and streams in private configuration. Manual and scheduled runs verify the binding against the grant before obtaining a checkpoint. Only provider/stream combinations implemented and granted appear in discovery. |
| D066 | The loopback mock checks an account selector and bearer token. The client resolves a token for each outbound request, uses fixed paths and disables redirects. Missing credentials, invalid grants and upstream access denial pause the affected job. Provider outages retain exponential backoff. |

### Verification on 2026-12-22

Maven verify passed 194 tests with no failures, errors or skips. The PostgreSQL migration test upgraded a V8 database with a leased job, preserving the old cursor at revision 7 and clearing its lease. The connector tests cover duplicate registration rollback, tenant and capability checks, redirects, missing or rejected credentials and independent recovery.

Newman passed 27 requests and 27 assertions against the packaged app, standalone mock and disposable PostgreSQL 17 database. After tenant creation the app restarted with the new grants. External customer ID `CUS-101` projected as Alex Johnson and Sam Wilson in separate accounts. RetailCo alone received order `ORD-501` at version 2, PAID. All three jobs succeeded and were paused at the end. See the [lab guide](DAY21_PROVIDER_ACCOUNTS.md) and [Postman collection](../requests/day21-provider-accounts.postman_collection.json).

Interview question — What could happen if a connector reuses its old cursor after switching provider accounts? How does changing a token behind a stable reference avoid that problem?

Next steps include inbound caller authorization, managed credentials and safe reconciliation. The current outbound authentication applies only to the local mock.

## Day 22 | Distributed rate limiting and provider quotas

| ID | Decision |
| --- | --- |
| D067 | V10 keys each bucket by tenant and source because V9 enforces a unique account binding. Customer and order streams share a quota, while checkpoints and leases remain stream-specific. New accounts start with 10 tokens and refill at 1 token per second by default. |
| D068 | Acquire a permit after credential validation. Lock the row, read the database clock, preserve fractional tokens and commit before HTTP. A timeout still consumes a permit because the provider may have counted the attempt. |
| D069 | An upstream 429 extends the persistent account cooldown. Local deferrals release the matching live lease and preserve the failure count. The next attempt must satisfy both the cooldown and the token deadline. |

### Verification on 2026-12-22

Maven verify passed all 211 tests, including 47 connector integration tests and 12 bucket and Retry-After tests. Twenty concurrent acquisitions against a three-token PostgreSQL bucket granted three permits. The HTTP test acquired the same quota row with NOWAIT while serving the request, confirming that the client released its lock before sending. See the [Day 22 lab](DAY22_PROVIDER_QUOTAS.md).

The packaged app passed the 27 Day 21 Newman requests and assertions. With two JVMs sharing PostgreSQL 17, a three-token RetailCo bucket admitted three of 20 simultaneous customer and order requests. Seventeen returned 429, two completed with 200 and one returned 409 in a concurrent checkpoint race. ShopCo still succeeded. After both instances stopped, a fresh instance deferred RetailCo with the same receipt count and checkpoint revisions.

Interview question — Why does adding a second application instance increase the effective quota of a per-process limiter? How does locking a shared bucket preserve the account limit while allowing other accounts to proceed?

## Day 23 | M8a customer reconciliation preview

| ID | Decision |
| --- | --- |
| D070 | Replay one MOCK_CRM customer page from the beginning using the existing account, stream handler, validation and quota. A missing checkpoint returns 409 without creating one. Keep receipts, projections, checkpoints and schedules unchanged. |
| D071 | After HTTP, reread the checkpoint and load matching receipts in one read-only Repeatable Read transaction. A changed checkpoint returns `STALE_PREVIEW`. An unequal page boundary returns `INCONCLUSIVE`. Both suppress all comparisons. |
| D072 | Reject duplicate provider IDs. Batch by tenant, source and external IDs using the existing unique index. Share event type and JSON equivalence rules with ingestion. Show only identifiers and classifications for discrepancies. |

### Verification on 2026-12-23

Maven verify passed all 225 tests with zero failures, errors or skips. The 14 new PostgreSQL 17 integration cases include 13 preview API cases and one test of a concurrent commit between queries. The connection pool had zero active connections while the preview waited for the mock CRM.

The [Day 23 lab](DAY23_RECONCILIATION.md) covers the missed-event scenario, operator responses and the recovery boundary. Two previews detected the same omitted event while preserving the checkpoint, full receipt and projected customer. An empty sync during HTTP invalidated the preview even with an unchanged cursor. A separate commit between the two snapshot reads became visible only on the next comparison.

Interview question — How would you extend this to multiple pages if the provider changes history during a scan? Identify what must be stable before declaring an event missing.

## Day 24 | M8b — Controlled missing-receipt repair

### Verification on 2026-12-24

Maven verify passed all 239 tests with zero failures, errors or skips. The 14 repair integration tests cover the [Day 24 lab](DAY24_RECOVERY.md), selection and access checks, shared quota, conflicting content, overlapping repairs, stale checkpoints and version protection. The mock CRM's opt-in `omit-102-once` mode reproduces a missed event without deleting local data.

The packaged app ran over HTTP with the standalone mock and disposable PostgreSQL 17. The first preview found one missing receipt. Repair inserted CRM-EVT-102, a retry reported `ALREADY_PRESENT` with a distinct audit ID, and the next preview matched both IDs. The worker produced two customers. Both audits persisted and the entire checkpoint row stayed unchanged at revision 1.

A second Maven verification passed all 239 tests. A separate HTTP run exercised all 21 application routes under `/api/v1`, including both sync streams, schedule configuration and lookup, signed webhook retries and unified customer context. Five rejected repair requests left the receipt and audit counts unchanged. The worker completed all five test events, and the unified context contained two identities, one order and one ticket.

The concurrency tests observed PostgreSQL blocking on a competing receipt insert and on the final checkpoint lock. Direct ingestion won with one receipt. A revision change during the lock wait rolled back the whole repair. A separate test forced an audit constraint failure and verified that its receipt rolled back. A version 1 recovery left the existing version 5 projection intact.

Interview question — How can an operator safely retry after losing the HTTP response if the checkpoint has advanced? What evidence does a successful-operation audit provide, and when would a request idempotency key be necessary?

Next steps include bounded multi-page reconciliation with a persistent run cursor, then cross-transport identity, automated identity resolution and golden records.

## Day 25 | M8c — Durable multi-page reconciliation

A run freezes the existing customer checkpoint as its target. Each caller-driven step fetches one bounded page through the shared provider account and quota. A short Read Committed transaction then locks the scoped run, verifies the revision and scan cursor, and commits the page, observations and cumulative progress together. Flyway V12 stores event IDs and outcomes without customer payloads.

The [restart lab](DAY25_RECONCILIATION_RUNS.md) exercises creation, progress, stepping and keyset-paginated discrepancies. A transient upstream error leaves the run retryable. An unreachable boundary, a repeated cursor, duplicate IDs or an exhausted page budget ends the scan as inconclusive. Only a completed run has final results. Each page observes local receipts at comparison time. Future scan-driven repair must recheck current state.

### Verification on 2026-12-24

Maven verify passed 255 tests including 16 new integration tests. The concurrent step test proved that two provider calls can race but only one page commits. A forced database failure rolled back observations and counters together.

All 11 Postman requests passed against a packaged app, the standalone mock and PostgreSQL 17. After page one, the JVM was stopped and restarted with both defaults changed to 1. The run retained its original page size 2 and budget 100. It completed at revision 2 with three checked, two matched, CRM-EVT-102 missing and zero conflicts. SQL confirmed two persisted pages, three observations and unchanged raw receipts and live checkpoint.

## Day 26 implementation and verification — 2026-12-26

The [automatic reconciliation lab](DAY26_AUTOMATIC_RECONCILIATION.md) covers the worker lifecycle. V13 upgrades existing runs to manual mode and keeps their scan state. The dedicated scheduler is opt-in. A worker claims one page, commits the claim before HTTP, then verifies ownership under the row lock and at the final write. Losing ownership rolls back the whole page. Automatic progress reports the next attempt while running. Claims and retries preserve the revision. A terminal failure advances it once.

Maven verify passed 272 tests with zero failures, errors or skips. Seventeen new cases cover upgrades, locked candidates, competing workers, lease replacement at the same revision, expiry after observation insertion, authorization, quota isolation, retry deadlines, terminal outcomes and automatic progress. The migration test protects the V12 completion timestamp rule. During development, PostgreSQL rejected FAILED transitions because the old reason check remained in place. Inspecting the generated constraints identified the correct V12 check to replace.

The [Day 26 Postman collection](../requests/day26-automatic-reconciliation.postman_collection.json) passed six requests and six assertions on the packaged application. In a separate PostgreSQL 17 lab, the first JVM stopped after page one. A replacement resumed without manual steps. The completed scan checked three events, matched two and found CRM-EVT-102 missing, with zero conflicts. SQL confirmed unchanged receipts and live checkpoint. Two concurrent JVMs then handled separate accounts. Across all three runs, five pages persisted and no lease or due time remained.

A follow-up HTTP check covered all 25 application routes. PowerShell sent an empty POST with a form content type and the JSON handler returned 415. The controller now accepts a zero-byte POST as manual creation and rejects nonempty form submissions. A regression test covers both. The repeated HTTP run verified both sync streams, idempotent repair and signed webhook retries, five completed events and a unified context with two identities, one order and one ticket.

Each provider attempt can spend quota even if a lease expires. The final fence protects committed progress. Automatic reconciliation still records observations only. A later recovery operation must revalidate any proposed repairs.
