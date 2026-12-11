# ContextFabric — Project Journal

**Last updated:** 2026-12-09 · Day 10  
**Current milestone:** M1 source registration implemented in memory (static review complete; runtime verification pending). M2 tenant registry and PostgreSQL persistence is the next assignment.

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
| 10 | Business domain; tenant registry and PostgreSQL persistence | Next assignment; design proposed below |

## 4. Current implementation (source review, 2026-12-09)

Package `com.contextfabric.source`: `SourceController`, `SourceService`, `RegisterSourceRequest`, `SourceResponse`, `SourceType`, `SourceStatus`, `SourceExceptionHandler`, `SourceNotFoundException`.

API base: `/api/v1/tenants/{tenantId}/sources`.
- POST registers source with UUID, tenant string, name, type and REGISTERED status; HTTP 201 + Location.
- GET `/{sourceId}` checks tenant ownership and returns 404 if missing/mismatched.
- GET lists tenant sources, sorted by UUID.
- Request validates nonblank name and nonnull type. Custom not-found errors use ProblemDetail.
- Service currently uses ConcurrentHashMap<UUID, SourceResponse>. No persistence, actual tenant registry, auth, connector configuration or automatic ingestion.

Review backlog: separate storage/domain model from API DTO; bound name and tenant ID length; verify MVC validation/errors with tests; enforce tenant existence; add scoped database queries and pagination later; decide registration idempotency and duplicate-name policy; never rely on path tenant ID for authorization.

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
| D008 | Proposed M2 | Shared PostgreSQL schema with tenant_id columns, foreign key from sources to tenants, and tenant-scoped queries. Separate schemas/databases are alternatives for stronger isolation. |
| D009 | Proposed M2 | Retain existing string tenant IDs for compatibility; bound to 64 characters, use UUID source IDs. No implicit tenant creation on source POST. Local test tenants seeded explicitly. |
| D010 | Proposed M2 | Start with Spring JdbcClient and explicit SQL before ORM/JPA; learn SQL, constraints and mapping directly. Flyway owns versioned migrations; do not edit applied migrations. |
| D011 | Proposed M2 | Source names not unique by default; no business requirement yet. Optional idempotency keys or unique naming policy require a separate decision. |
| D012 | Proposed M2 | Local PostgreSQL 17 Docker image with named volume and loopback-only port binding; credentials via environment variables. Not a production configuration. |

## 6. Milestones and acceptance criteria

- [x] M0: Plain Java learning prototypes and HTTP experiments (reported output/review as above).
- [x] M1 implementation: Spring source registration controller/service/DTOs and error handler submitted and reviewed.
- [ ] M1 verification: Maven test output, application health and HTTP status/Location, invalid name/type, unknown ID and wrong-tenant tests.
- [ ] M2a: Local PostgreSQL running via Compose; Flyway migration creates tenants and sources; inspect schema and demonstrate foreign key violation.
- [ ] M2b: Explicit tenant registry (seed local tenants first); repository-based source persistence with JdbcClient; get/list SQL scoped by tenant; unknown tenant handled explicitly; restart preserves records.
- [ ] M2c: Unit and PostgreSQL integration tests (Testcontainers); concurrent registration and tenant isolation tests; discuss transactions, indexes and connection pool behavior.
- [ ] M3: Durable raw ingestion, JSONB, source event identity, idempotent acceptance and processing recovery.
- [ ] M4: REST/webhook connector configuration, secret references, safe outbound HTTP and retries/checkpoints; no unrestricted user-provided URLs before SSRF protection.
- [ ] M5: Canonical data model, normalization, identity mappings, provenance, entity context API.
- [ ] M6: Authenticated tenant membership and authorization, audit, observability, operational hardening and load tests (required before exposing to untrusted clients).
- [ ] M7: CI/CD, AWS deployment, scaling measurements and justified distributed enhancements.

## 7. Risks and open questions

- Authentication/authorization absent: local development only; database foreign keys do not authorize a caller.
- No durable raw ingestion yet; prior queues/maps lose work on restart. No exactly-once claim.
- Retry processing can repeat side effects; transactional boundaries and attempt ownership needed.
- Connector timeout can include queue time and not cancel active work. Propagate actual network timeouts; handle rejected ingestion submissions.
- Define tenant onboarding, source credential handling, name uniqueness, source configuration and lifecycle as requirements become concrete.
- Source registration tests, current pom.xml, and full GitHub state not independently verified in this review.

## 8. Update convention

At each milestone add: date/day, what changed, evidence (test command/output or commit/PR), decisions and rationale, failures/trade-offs, next steps. Mark verified results separately from self-reported completion. Preserve decision history; supersede rather than silently rewrite important decisions. Keep the journal concise and never include secrets.
