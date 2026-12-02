package com.engine.parquetduckdb.demo;

import com.engine.parquetduckdb.model.OrderRecord;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Deterministic, low-allocation streaming {@link Iterator} generating realistic
 * {@link OrderRecord} datasets across a 2-year window with skewed tenants/statuses,
 * nullable fields, {@link BigDecimal} monetary amounts, and Turkish UTF-8 customer names.
 */
public final class SyntheticOrderGenerator implements Iterator<OrderRecord> {

    public static final long DEFAULT_SEED = 0x5EED_2026_1202L;

    private static final long BASE_EPOCH_SECONDS =
            LocalDateTime.of(2024, 1, 1, 0, 0, 0).toEpochSecond(ZoneOffset.UTC);
    private static final long TWO_YEAR_SPAN_SECONDS = 731L * 24L * 3600L; // 2024-01-01 .. 2025-12-31 (2024 is leap year)

    private static final String[] TENANTS = {
            "tenant-alpha",   // ~30%
            "tenant-beta",    // ~25%
            "tenant-gamma",   // ~20%
            "tenant-delta",   // ~12%
            "tenant-epsilon", // ~8%
            "tenant-zeta"     // ~5%
    };

    private static final String[] REGIONS = {
            "tr-istanbul",
            "eu-central",
            "us-east",
            "uk-london",
            "ap-south"
    };

    private static final String[] STATUSES = {
            "PAID",       // ~35%
            "DELIVERED",  // ~25%
            "SHIPPED",    // ~18%
            "PENDING",    // ~12%
            "CANCELLED",  // ~6%
            "REFUNDED"    // ~4%
    };

    private static final String[] CUSTOMER_NAMES = {
            "Çağrı Yılmaz",
            "Şebnem Öztürk",
            "İbrahim Gündoğdu",
            "Ayşe Demir",
            "Gökhan Çelik",
            "Merve Aydın",
            "Özgür Kaya",
            "Füsun Şahin",
            "Emre Kılıç",
            "Zeynep Arslan",
            "Burak Erdoğan",
            "Elif Çetin",
            "Hüseyin Aksoy",
            "Deniz Koç",
            "Selin Yıldız",
            "Kerem Özdemir"
    };

    private static final double[] DISCOUNT_RATES = {
            0.00, 0.05, 0.10, 0.125, 0.15, 0.20, 0.25, 0.30
    };

    private static final String[] METADATA_SAMPLES = {
            "{\"channel\":\"web\",\"currency\":\"TRY\",\"tier\":\"gold\"}",
            "{\"channel\":\"mobile\",\"currency\":\"USD\",\"tier\":\"standard\"}",
            "{\"channel\":\"api\",\"currency\":\"EUR\",\"tier\":\"enterprise\"}",
            "{\"channel\":\"marketplace\",\"currency\":\"TRY\",\"tier\":\"silver\"}",
            "{\"channel\":\"pos\",\"currency\":\"GBP\",\"tier\":\"platinum\"}"
    };

    private final long totalRows;
    private long produced;
    private long state;

    public SyntheticOrderGenerator(long totalRows) {
        this(totalRows, DEFAULT_SEED);
    }

    public SyntheticOrderGenerator(long totalRows, long seed) {
        if (totalRows < 0) {
            throw new IllegalArgumentException("totalRows must be >= 0, got: " + totalRows);
        }
        this.totalRows = totalRows;
        this.produced = 0L;
        this.state = seed == 0L ? DEFAULT_SEED : seed;
    }

    public static SyntheticOrderGenerator iterator(long totalRows) {
        return new SyntheticOrderGenerator(totalRows, DEFAULT_SEED);
    }

    public static SyntheticOrderGenerator iterator(long totalRows, long seed) {
        return new SyntheticOrderGenerator(totalRows, seed);
    }

    public static Iterable<OrderRecord> iterable(long totalRows, long seed) {
        return () -> new SyntheticOrderGenerator(totalRows, seed);
    }

    public static Stream<OrderRecord> stream(long totalRows) {
        return stream(totalRows, DEFAULT_SEED);
    }

    public static Stream<OrderRecord> stream(long totalRows, long seed) {
        SyntheticOrderGenerator gen = new SyntheticOrderGenerator(totalRows, seed);
        Spliterator<OrderRecord> spliterator = Spliterators.spliterator(
                gen, totalRows, Spliterator.ORDERED | Spliterator.NONNULL | Spliterator.SIZED | Spliterator.SUBSIZED);
        return StreamSupport.stream(spliterator, false);
    }

    @Override
    public boolean hasNext() {
        return produced < totalRows;
    }

    @Override
    public OrderRecord next() {
        if (produced >= totalRows) {
            throw new NoSuchElementException("Exhausted SyntheticOrderGenerator at " + produced + " rows");
        }
        long id = ++produced;

        long r1 = nextLong();
        long r2 = nextLong();
        long r3 = nextLong();

        // Deterministic UUID v4-shaped identifier without SecureRandom overhead
        long msb = (r1 & ~0xF000L) | 0x4000L;
        long lsb = (r2 & 0x3FFF_FFFF_FFFF_FFFFL) | 0x8000_0000_0000_0000L;
        java.util.UUID eventId = new java.util.UUID(msb, lsb);

        String tenantId = pickTenant((int) ((r1 >>> 32) & 0xFF));
        String status = pickStatus((int) ((r1 >>> 40) & 0xFF));
        String region = REGIONS[(int) (((r1 >>> 48) & 0x7FFF) % REGIONS.length)];

        // ~5% NULL customer_name to exercise nullable VARCHAR handling
        int custBucket = (int) ((r2 >>> 16) & 0xFF);
        String customerName = custBucket < 13
                ? null
                : CUSTOMER_NAMES[(int) (((r2 >>> 24) & 0x7FFF) % CUSTOMER_NAMES.length)];

        // Skewed monetary amount in [5.0000, 25000.0000] with 4 decimal places
        long baseCents = 500L + (Math.floorMod(r3, 250_000L));
        long highTail = ((r3 >>> 32) & 0xF) == 0 ? Math.floorMod(r2, 2_000_000L) : 0L;
        long scaledAmount = (baseCents + highTail) * 100L + Math.floorMod(r1, 100L);
        BigDecimal amount = BigDecimal.valueOf(scaledAmount, OrderRecord.AMOUNT_SCALE);

        // ~25% NULL discount_rate to exercise nullable DOUBLE + NULLS FIRST / NULLS LAST
        int discRoll = (int) ((r2 >>> 40) & 0xFF);
        Double discountRate = discRoll < 64
                ? null
                : DISCOUNT_RATES[(int) (((r2 >>> 48) & 0x7F) % DISCOUNT_RATES.length)];

        int itemCount = 1 + (int) (Math.floorMod(r3 >>> 12, 20L));
        boolean priority = ((r3 >>> 20) & 0x7) == 0; // ~12.5% priority orders

        // Uniformly scattered across 2-year window so unsorted vs sorted zone-maps contrast sharply
        long secOffset = Math.floorMod(r3 ^ (r1 >>> 7), TWO_YEAR_SPAN_SECONDS);
        LocalDateTime createdAt = LocalDateTime.ofEpochSecond(BASE_EPOCH_SECONDS + secOffset, 0, ZoneOffset.UTC);
        LocalDate orderDate = createdAt.toLocalDate();

        // ~15% NULL metadata_json
        int metaRoll = (int) ((r1 >>> 56) & 0xFF);
        String metadataJson = metaRoll < 38
                ? null
                : METADATA_SAMPLES[(int) (((r3 >>> 28) & 0x7F) % METADATA_SAMPLES.length)];

        return new OrderRecord(
                id,
                eventId,
                tenantId,
                status,
                region,
                customerName,
                amount,
                discountRate,
                itemCount,
                priority,
                createdAt,
                orderDate,
                metadataJson
        );
    }

    private long nextLong() {
        long z = (state += 0x9E37_79B9_7F4A_7C15L);
        z = (z ^ (z >>> 30)) * 0xBF58_476D_1CE4_E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D0_49BB_1331_11EBL;
        return z ^ (z >>> 31);
    }

    private static String pickTenant(int bucket256) {
        int pct = (bucket256 * 100) / 256;
        if (pct < 30) return TENANTS[0];
        if (pct < 55) return TENANTS[1];
        if (pct < 75) return TENANTS[2];
        if (pct < 87) return TENANTS[3];
        if (pct < 95) return TENANTS[4];
        return TENANTS[5];
    }

    private static String pickStatus(int bucket256) {
        int pct = (bucket256 * 100) / 256;
        if (pct < 35) return STATUSES[0];
        if (pct < 60) return STATUSES[1];
        if (pct < 78) return STATUSES[2];
        if (pct < 90) return STATUSES[3];
        if (pct < 96) return STATUSES[4];
        return STATUSES[5];
    }
}
