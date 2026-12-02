package com.engine.parquetduckdb.api;

import com.sun.net.httpserver.Headers;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Production security, CORS, owner isolation, and TTL cleanup configuration for {@link ParquetApiServer}.
 */
public record ApiSecurityConfig(
        List<String> allowedOrigins,
        String apiKey,
        boolean enforceOwnerIsolation,
        Duration snapshotTtl,
        Duration exportTtl,
        Duration cleanupInterval
) {
    public static final Duration DEFAULT_SNAPSHOT_TTL = Duration.ofHours(24);
    public static final Duration DEFAULT_EXPORT_TTL = Duration.ofHours(6);
    public static final Duration DEFAULT_CLEANUP_INTERVAL = Duration.ofSeconds(60);

    public ApiSecurityConfig {
        allowedOrigins = (allowedOrigins == null || allowedOrigins.isEmpty())
                ? List.of("*")
                : List.copyOf(allowedOrigins);
        if (apiKey != null && apiKey.isBlank()) {
            apiKey = null;
        }
        snapshotTtl = snapshotTtl == null ? DEFAULT_SNAPSHOT_TTL : snapshotTtl;
        exportTtl = exportTtl == null ? DEFAULT_EXPORT_TTL : exportTtl;
        cleanupInterval = cleanupInterval == null ? DEFAULT_CLEANUP_INTERVAL : cleanupInterval;
        if (snapshotTtl.isNegative()) {
            throw new IllegalArgumentException("snapshotTtl must not be negative");
        }
        if (exportTtl.isNegative()) {
            throw new IllegalArgumentException("exportTtl must not be negative");
        }
        if (cleanupInterval.isNegative() || cleanupInterval.isZero()) {
            throw new IllegalArgumentException("cleanupInterval must be > 0");
        }
    }

    public static ApiSecurityConfig devDefaults() {
        return new ApiSecurityConfig(
                List.of("*"),
                null,
                false,
                DEFAULT_SNAPSHOT_TTL,
                DEFAULT_EXPORT_TTL,
                DEFAULT_CLEANUP_INTERVAL
        );
    }

    public boolean requiresAuth() {
        return apiKey != null && !apiKey.isEmpty();
    }

    public boolean allowsWildcardOrigin() {
        return allowedOrigins.contains("*");
    }

    public String resolveAllowedOriginHeader(String requestOrigin) {
        if (allowsWildcardOrigin()) {
            return "*";
        }
        if (requestOrigin == null || requestOrigin.isBlank()) {
            return null;
        }
        for (String allowed : allowedOrigins) {
            if (allowed.equalsIgnoreCase(requestOrigin.trim())) {
                return allowed;
            }
        }
        return null;
    }

    public boolean isAuthorized(Headers headers) {
        if (!requiresAuth()) {
            return true;
        }
        if (headers == null) {
            return false;
        }
        String candidate = null;
        String auth = headers.getFirst("Authorization");
        if (auth != null && auth.regionMatches(true, 0, "Bearer ", 0, 7)) {
            candidate = auth.substring(7).trim();
        }
        if (candidate == null || candidate.isEmpty()) {
            String xKey = headers.getFirst("X-API-Key");
            if (xKey != null && !xKey.isBlank()) {
                candidate = xKey.trim();
            }
        }
        if (candidate == null || candidate.isEmpty()) {
            return false;
        }
        return MessageDigest.isEqual(
                apiKey.getBytes(StandardCharsets.UTF_8),
                candidate.getBytes(StandardCharsets.UTF_8)
        );
    }

    public String extractOwner(Headers headers) {
        if (headers == null) {
            return "anonymous";
        }
        String user = headers.getFirst("X-User-Id");
        if (user == null || user.isBlank()) {
            user = headers.getFirst("X-Tenant-Id");
        }
        if (user == null || user.isBlank()) {
            return "anonymous";
        }
        String trimmed = user.trim();
        if (trimmed.length() > 128) {
            trimmed = trimmed.substring(0, 128);
        }
        return Objects.requireNonNull(trimmed);
    }
}
