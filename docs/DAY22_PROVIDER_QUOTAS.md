# Day 22 · Distributed provider quotas

Manual and scheduled syncs share a PostgreSQL token bucket for each provider account. V9 binds an account to a single source. V10 therefore keys `provider_rate_limits` by tenant and source. A customer pull on one instance can consume the last token available for an order pull on another instance.

## How a sync consumes quota

1. The sync service checks the grant and stream. The HTTP client resolves the credential and builds the request.
2. A short transaction initializes a full bucket on first use, locks the row and reads database time. The limiter adds elapsed seconds times the refill rate, preserving fractions up to capacity. A backwards clock keeps the previous refill timestamp.
3. Admission requires a full token and an expired cooldown. The limiter persists the balance and commits before HTTP begins. Timeouts and errors consume their permits.
4. An upstream 429 starts a separate transaction that keeps the later of the existing and requested deadlines. The limiter accepts seconds or an HTTP date, with a five-second minimum and 60-second fallback. Requests already in flight can finish.
5. The scheduler checks the lease, defers the job until both conditions are met and releases the lease. Local deferrals preserve the failure count. Upstream 429s increment it. Successful pages reset it.

New accounts default to ten tokens with a refill of one token per second. Configure these defaults through `contextfabric.connector.rate-limit.capacity` and `contextfabric.connector.rate-limit.refill-per-second`. Existing rows retain their own settings across restarts. Stored balances reflect the last refill calculation. Compare `blocked_until` with database time to tell whether a cooldown is active.

## Exercise the shared bucket

Use an isolated lab database. Complete the [Day 21 Postman lab](DAY21_PROVIDER_ACCOUNTS.md) once with the new application to initialize the accounts and pause the schedules. Open psql with `docker compose exec postgres psql -U contextfabric -d contextfabric`.

```sql
SELECT c.provider_account_id, q.capacity, q.refill_per_second, q.tokens,
       q.last_refill_at, q.blocked_until, clock_timestamp() AS db_now
FROM provider_rate_limits q
JOIN source_connections c USING (tenant_id, source_id);

SELECT c.provider_account_id, j.stream_name, p.revision, j.enabled,
       j.next_run_at, j.consecutive_failures, j.last_error_code, j.lease_until
FROM connector_sync_jobs j
JOIN source_connections c USING (tenant_id, source_id)
LEFT JOIN connector_checkpoints p USING (tenant_id, source_id, stream_name)
ORDER BY c.provider_account_id, j.stream_name;
```

For this exercise give RetailCo one token that takes 100 seconds to refill.

```sql
UPDATE provider_rate_limits q
SET capacity = 1, tokens = 1, refill_per_second = 0.01,
    last_refill_at = clock_timestamp(), blocked_until = NULL
FROM source_connections c
WHERE (q.tenant_id, q.source_id) = (c.tenant_id, c.source_id)
  AND c.provider_code = 'MOCK_CRM' AND c.provider_account_id = 'retail-001';
```

Send these empty POST requests in order within 100 seconds. Use fresh requests with the Day 21 collection variables because the original folder C assertions expect a fresh account.

```http
POST {{providerBaseUrl}}/api/v1/tenants/{{retailTenantId}}/sources/{{retailSourceId}}/sync/customer-changes

POST {{providerBaseUrl}}/api/v1/tenants/{{retailTenantId}}/sources/{{retailSourceId}}/sync/order-changes

POST {{providerBaseUrl}}/api/v1/tenants/{{shopTenantId}}/sources/{{shopSourceId}}/sync/customer-changes
```

Expect 200, 429 and 200. The order response includes `errorCode=ACCOUNT_RATE_LIMITED`. The `Retry-After` header and `retryAfterSeconds` report the same wait rounded up to whole seconds. Check that the order checkpoint revision stayed at its previous value.

Enable RetailCo order polling with the folder C schedule PUT while the bucket is empty. Inspect the job for `ACCOUNT_RATE_LIMITED`, a released lease, the previous failure count and a future `next_run_at`. Pause the job with folder D and restore the default lab policy.

```sql
UPDATE provider_rate_limits q
SET capacity = 10, tokens = 10, refill_per_second = 1, last_refill_at = clock_timestamp()
FROM source_connections c
WHERE (q.tenant_id, q.source_id) = (c.tenant_id, c.source_id)
  AND c.provider_code = 'MOCK_CRM' AND c.provider_account_id = 'retail-001';
```

## Exercise a provider cooldown

Use the Day 21 launcher with `normal 429` for the two mock modes. Enable RetailCo order polling. The first attempt receives an upstream 429. The mock omits the hint, so the limiter persists a 60-second cooldown. Confirm `CRM_RATE_LIMITED` and one additional failure on the order job. A manual RetailCo customer pull during that window receives 429 locally. ShopCo customer pulls still succeed. Restore `normal normal`, let the deadline pass and check that the next successful order poll resets the failure count. Pause the job.

**Interview question** — Why read database time after locking the bucket? A transaction can wait for another worker that has already spent or refilled tokens. Reading the clock after the lock aligns the elapsed time with the row version the worker receives.
