package com.contextfabric.connector.ratelimit;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import com.contextfabric.connector.connection.ConnectionContext;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class ProviderRateLimitRepository {

    record LockedLimit(TokenBucket bucket, Instant blockedUntil) {}

    private final JdbcClient jdbc;
    private final int capacity;
    private final BigDecimal refillPerSecond;

    public ProviderRateLimitRepository(JdbcClient jdbc,
            @Value("${contextfabric.connector.rate-limit.capacity}") int capacity,
            @Value("${contextfabric.connector.rate-limit.refill-per-second}") BigDecimal refillPerSecond) {
        if (capacity <= 0 || refillPerSecond.signum() <= 0 || refillPerSecond.stripTrailingZeros().scale() > 12
                || refillPerSecond.compareTo(BigDecimal.TEN.pow(12)) >= 0) {
            throw new IllegalArgumentException("Invalid provider bucket capacity or refill rate");
        }
        this.jdbc = jdbc;
        this.capacity = capacity;
        this.refillPerSecond = refillPerSecond;
    }

    LockedLimit lock(ConnectionContext connection) {
        account("""
                INSERT INTO provider_rate_limits (tenant_id, source_id, capacity, refill_per_second, tokens)
                VALUES (:tenantId, :sourceId, :capacity, :refill, :capacity)
                ON CONFLICT (tenant_id, source_id) DO NOTHING
                """, connection).param("capacity", capacity).param("refill", refillPerSecond).update();

        return account("""
                SELECT capacity, refill_per_second, tokens, last_refill_at, blocked_until
                FROM provider_rate_limits
                WHERE tenant_id = :tenantId AND source_id = :sourceId
                FOR UPDATE
                """, connection).query((row, index) -> {
                    var bucket = new TokenBucket(row.getInt("capacity"), row.getBigDecimal("refill_per_second"),
                            row.getBigDecimal("tokens"), row.getObject("last_refill_at", OffsetDateTime.class).toInstant());
                    var blocked = row.getObject("blocked_until", OffsetDateTime.class);
                    return new LockedLimit(bucket, blocked == null ? null : blocked.toInstant());
                }).single();
    }

    Instant databaseTime() {
        return jdbc.sql("SELECT clock_timestamp()").query(OffsetDateTime.class).single().toInstant();
    }

    void save(ConnectionContext connection, TokenBucket bucket) {
        account("""
                UPDATE provider_rate_limits SET tokens = :tokens, last_refill_at = :refilled
                WHERE tenant_id = :tenantId AND source_id = :sourceId
                """, connection).param("tokens", bucket.tokens())
                .param("refilled", bucket.lastRefillAt().atOffset(ZoneOffset.UTC)).update();
    }

    Instant extendCooldown(ConnectionContext connection, Instant until) {
        return account("""
                UPDATE provider_rate_limits SET blocked_until = GREATEST(blocked_until, :until)
                WHERE tenant_id = :tenantId AND source_id = :sourceId
                RETURNING blocked_until
                """, connection).param("until", until.atOffset(ZoneOffset.UTC))
                .query(OffsetDateTime.class).single().toInstant();
    }

    private JdbcClient.StatementSpec account(String sql, ConnectionContext connection) {
        return jdbc.sql(sql).param("tenantId", connection.tenantId()).param("sourceId", connection.sourceId());
    }
}
