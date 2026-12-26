# ContextFabric learning progress

## 2026-12-09 — Application foundation

### Implemented

- Generated the Maven/Java Spring Boot application using Spring Initializr.
- Configured Spring Boot 4.2.0, Java 21, group `com.contextfabric`, artifact `contextfabric`, name `ContextFabric`, JAR packaging and package `com.contextfabric`.
- Included Web MVC, Validation, Actuator and the test starter.
- Included Maven wrappers and the generated application context smoke test.

### Verification completed

- `.\mvnw.cmd -B verify` completed with BUILD SUCCESS (one test, zero failures or errors).
- The packaged JAR started successfully with Java 21 and embedded Tomcat on port 8080.
- `GET /actuator/health` returned HTTP 200 with `status: UP`.
- Generated source and configuration remain uncommitted for review.

### Topics to understand next

These are learning checkpoints, not claims of completed understanding:

- How `main`, `SpringApplication.run` and `@SpringBootApplication` start the application context and embedded server.
- How Maven's parent POM and dependency management choose compatible library versions.
- How `test`, `package` and `verify` relate in the Maven lifecycle.
- Why a successful health response does not prove business behavior or tenant isolation.

### Next implementation exercise

Review the source registration feature below, then practice tracing a request through validation, controller and service before adding persistence.

### Interview questions

1. What does `@SpringBootApplication` combine, and where does component scanning start?
2. How does an executable Spring Boot JAR serve HTTP without a separately installed Tomcat?
3. What does a context startup test verify, and what does it leave untested?

## 2026-12-09 — In-memory source registration

### Implemented

- Added POST registration, GET by UUID and GET list under `/api/v1/tenants/{tenantId}/sources`.
- Added `REST` and `WEBHOOK` types and `REGISTERED` status using enums.
- Added immutable request/response records; `@Valid`, `@NotBlank` and `@NotNull` enforce the HTTP input contract.
- Injected `SourceService` into a thin `@RestController` through its constructor.
- Stored registrations in a singleton service's `ConcurrentHashMap<UUID, SourceResponse>`.
- Scoped reads to the requested tenant, returning the same 404 for absent and other-tenant sources.
- Added Problem Details errors and restricted the default server bind address to loopback for local development.
- Added API contract, invalid input, tenant scoping and concurrent registration tests.

### Verification completed

- `.\mvnw.cmd -B -ntp verify`: BUILD SUCCESS; 20 tests passed, zero failures or errors.
- The concurrency test registered 200 sources using eight worker threads and verified retrieval and tenant list counts.
- Packaged JAR HTTP smoke test: POST returned 201 with the expected body, GET by ID matched it, GET list contained it, and GET using another tenant returned 404.
- Stopped the temporary smoke-test application after verification. Changes remain uncommitted for review.

### Engineering observations

- A plain `HashMap` is unsuitable for simultaneous writes from HTTP request threads. `ConcurrentHashMap` provides thread-safe individual operations; it does not make a sequence of operations transactional.
- Immutable response records avoid later mutation of values shared between threads.
- Validation belongs at the HTTP boundary in this version. Calling the service directly bypasses MVC validation.
- JSON numeric enum input was initially accepted by the parser; a failing test exposed this, and numeric enum deserialization is now disabled.
- Storing a tenant ID and checking it during reads prevents accidental cross-tenant lookup, but callers can still impersonate any tenant without authentication.
- Records disappear on restart. Listing is an O(total sources) scan plus sorting and is not a consistent snapshot during concurrent writes.

### Review exercises and interview questions

1. Trace `POST` from JSON deserialization through `@Valid`, the controller and the injected service. Where does invalid input stop?
2. Explain why constructor injection makes the service dependency explicit and testable.
3. Debug a GET using the wrong tenant ID: which branch returns 404, and why should it match an unknown UUID's response?
4. Why does `ConcurrentHashMap` not make a future check-then-insert duplicate-name rule atomic? Compare `putIfAbsent` with a database unique constraint.
5. Reimplement `SourceService.list` yourself, then run the tenant scoping tests. How would its cost change with millions of registrations?

## 2026-12-09 — Manual API requests in VS Code

- Added `requests/sources.http` for the VS Code REST Client extension, using reusable base URL and tenant variables.
- Added named registration response chaining to retrieve the generated source UUID automatically.
- Included health, REST/webhook registration, retrieval, listing, tenant mismatch and invalid input examples with expected status comments.
- Documented setup and request ordering in the README. These requests support manual exploration; automated coverage remains in the Java tests.

## 2026-12-10 — PostgreSQL startup debugging

- Traced SQLSTATE `28P01` to PostgreSQL rejecting the application's credentials. A TCP `SELECT 1` authenticated with the running container's password.
- Reached Flyway after setting the JVM timezone to UTC. PostgreSQL had rejected the `Asia/Calcutta` timezone sent by the JDBC driver with SQLSTATE `22023`.
- Verified Flyway applied `V1` and reported schema version `1` on restart. With port `8080` occupied, ContextFabric started on `8081` and `/actuator/health` returned `UP`.
- Ran `.\mvnw.cmd -B -ntp verify` against the local setup. All 20 tests passed.
- Confirmed that Compose resolved a different password from the existing container's working credential. Added `start-local.ps1` to reuse that container, verify authentication over TCP, and start Spring Boot on port `8081` with a UTC JVM timezone. The launcher passed the health, source registration (`201`), and source retrieval (`200`) smoke checks.
- Interview question: How can a database readiness probe succeed while a Spring Boot application still fails on startup? Which checks distinguish service availability, authentication and migration status?

## 2026-12-10 — JDBC source repository

- Implemented parameterized source inserts, tenant-scoped lookup and listing, and explicit mapping from PostgreSQL UUID and text columns to the `Source` record.
- Verified against local PostgreSQL that a source round-trips and reads stay within the requested tenant. The integration test rolls back its fixtures. Maven verification passed all 21 tests.
- Service wiring and tenant onboarding are pending. The source HTTP API currently uses in-memory storage.

## 2026-12-10 — Source API persistence

- Wired `SourceService` to `SourceRepository`. Source registration, retrieval, and listing now use PostgreSQL. A registration for an unknown tenant returns HTTP 404.
- Maven verification passed all 22 tests against local PostgreSQL, including HTTP contract tests, tenant isolation, unknown-tenant registration, and concurrent writes.
- Confirmed `T-001` and `T-002` exist for the manual API requests. The tenant onboarding API and application restart smoke test are pending.

## 2026-12-16 — Order and ticket snapshots and unified customer context

- Routed customer, order, and ticket snapshots through one worker. Entity handlers validate full snapshots, and the worker handles invalid business events under its existing retry policy.
- Used source-scoped projection keys and guarded upserts. A newer snapshot updates the same internal UUID, an older or identical snapshot keeps the current provenance, and different content at the same version triggers a business failure.
- Queried identities, orders, and tickets separately in one read-only Repeatable Read transaction. Activity can arrive before a customer or mapping and become visible when a same-source customer joins the canonical identity.
- Preserved a fractional digit when serializing decimal values in the range relevant to 64-bit integer validation. An exponent-form value such as `2e0` can otherwise come back from JSONB as the integer `2`. [PostgreSQL JSON types](https://www.postgresql.org/docs/17/datatype-json.html)

### Practice and interview questions

1. Explain how PostgreSQL's guarded upsert and row lock make it safe to compare equal-version snapshots under concurrent delivery.
2. Sketch the rows produced by joining two orders and three tickets in one query. Explain how separate queries and Repeatable Read work together here.
3. Trace what happens if the lease expires after the projection write but before completion. Which write is rolled back, and how can the next worker resume?
4. Add a contract case for a 301-character ticket subject in `UnifiedCustomerContextTests` and show that its receipt reaches `RETRY_WAIT`.

## 2026-12-23 — M8a reconciliation preview

- Built the [Day 23 lab](../docs/DAY23_RECONCILIATION.md) around an omitted CRM change. Repeating the preview returns the same missing ID without altering business data. Every outbound attempt still uses provider quota.
- Reused ingestion's event type and JSON comparison rules. Batch lookup uses the tenant, source and external ID index. Matching uses one in-memory lookup per provider event.
- Verified both commit timings against PostgreSQL 17. An empty poll during HTTP invalidates the captured revision. A later commit between the checkpoint and receipt reads stays outside the reader's snapshot.

### Practice and interview questions

1. Run `ReconciliationReaderTests`. Predict what would change under Read Committed, try that isolation level locally, then restore Repeatable Read and explain the two outcomes.
2. Add a test with one match, one missing event and one conflict on the same page. Check that `checked = matched + missing + conflicts` and discrepancies retain provider order.
3. Why could a report with zero discrepancies still leave a customer projection out of date? Trace the path from a committed receipt to the event worker.

## 2026-12-24 — M8b controlled missing-event recovery

- Implemented the [Day 24 recovery lab](../docs/DAY24_RECOVERY.md) with a fresh authenticated provider read and explicit selection by external ID. Ingestion preserves original receipts. The worker applies the existing customer version rules.
- Practiced transaction boundaries and idempotency. A successful retry creates a new audit ID and returns `ALREADY_PRESENT`. Failed batches leave neither new receipts nor a success audit. Provider quota is accounted for separately.
- Observed a repair waiting on direct ingestion and another waiting on the checkpoint using PostgreSQL's `pg_blocking_pids`. Read Committed allowed the first to read the winning receipt. The second rolled back after the revision changed.

### Practice and interview questions

1. Explain why a revision check before HTTP can save quota but cannot replace the final row lock. Which transaction can still commit between those checks?
2. A client times out just after commit. Predict the receipt count and audit count after its retry. How would a request idempotency key change that answer?
3. Extend the direct ingestion race test with a different name for the same event ID. Predict which receipt survives, the HTTP status and the number of successful audits.

## 2026-12-24 — M8c durable multi-page reconciliation

- Followed a fixed provider target across two pages and a JVM restart in the [Day 25 lab](../docs/DAY25_RECONCILIATION_RUNS.md). The live checkpoint can move independently.
- Used one receipt query per page for a consistent statement snapshot. Bounded JVM memory comes with a storage cost of one observation per event per run.
- Combined an expected revision with a short row lock. The losing request gets HTTP 409 even if both requests spent a provider permit.

### Practice and interview questions

1. Lose the response for a committed step and retry with the same revision. Which read tells you whether the step committed?
2. Why does a unique constraint on the request cursor need `NULLS NOT DISTINCT` for page one?
3. Insert a receipt between two steps. Explain why a completed run can still show that ID as missing and how a repair should handle it.

## 2026-12-26 — M8d distributed reconciliation scheduling

- Ran the [automatic worker lab](../docs/DAY26_AUTOMATIC_RECONCILIATION.md). The scheduler triggers a poll. PostgreSQL decides which row is due and owns the recovery state across restarts.
- Used one short claim transaction, provider I/O with no open transaction and a separate fenced page commit. The final statement checks expiry even if the worker acquired the row lock earlier.
- Distinguished a local quota denial from a provider rejection. Only the latter spends retry budget. Both release the worker for other accounts.

### Practice and interview questions

1. Both workers have revision 1. Demonstrate why an expired worker's response cannot advance the new owner's cursor or change its retry deadline.
2. Predict how a 30-second lease behaves if a worker stops immediately after claiming a page. Repeat for a crash immediately after commit.
3. Explain why a scheduler delay of one second can coexist with a per-run retry delay of 40 seconds. Which timestamp determines eligibility?
