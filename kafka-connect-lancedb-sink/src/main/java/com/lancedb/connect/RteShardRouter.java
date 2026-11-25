package com.lancedb.connect;

import com.fasterxml.jackson.databind.JsonNode;
import com.lancedb.uniffi.DataType;
import com.lancedb.uniffi.RteSharding;
import com.lancedb.uniffi.SchemaField;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Computes, for one JSON row, a key identifying the RTE (MemWAL) shard the row routes to under a
 * table's installed sharding spec.
 *
 * <p>The MemWAL requires every row of a single {@code merge_insert} call to route to the same
 * shard, so {@link LanceDbSinkTask} groups rows by this key before writing. Two rows with equal
 * keys are guaranteed to land on the same shard:
 *
 * <ul>
 *   <li>unsharded -- every row gets the same key;
 *   <li>identity -- the key is the sharding column's value;
 *   <li>bucket -- the key is the bucket index, computed with the exact Murmur3 variant Lance
 *       uses ({@code lance::dataset::mem_wal::sharding}), dispatched on the column's type in the
 *       table schema. When that type is unknown or not hashable here, the key falls back to the
 *       column's value, which is still correct (equal values always share a bucket) but yields
 *       smaller writes.
 * </ul>
 */
final class RteShardRouter {
    private static final Object SINGLE_SHARD = "unsharded";
    private static final int MURMUR3_SEED = 0;

    private enum Mode {
        UNSHARDED,
        IDENTITY,
        BUCKET
    }

    private final Mode mode;
    private final String column;
    private final int numBuckets;
    /** Column type in the table schema, or {@code null} when unknown. Only used in BUCKET mode. */
    private final DataType columnType;

    private RteShardRouter(Mode mode, String column, int numBuckets, DataType columnType) {
        this.mode = mode;
        this.column = column;
        this.numBuckets = numBuckets;
        this.columnType = columnType;
    }

    /**
     * @param schema the table schema, used to hash bucket-sharding values with the column's real
     *     type; may be {@code null} if it could not be read
     */
    static RteShardRouter forSpec(RteSharding sharding, List<SchemaField> schema) {
        if (sharding instanceof RteSharding.Bucket bucket) {
            return new RteShardRouter(
                    Mode.BUCKET, bucket.column(), bucket.numBuckets(), typeOf(schema, bucket.column()));
        }
        if (sharding instanceof RteSharding.Identity identity) {
            return new RteShardRouter(Mode.IDENTITY, identity.column(), 0, null);
        }
        return new RteShardRouter(Mode.UNSHARDED, null, 0, null);
    }

    private static DataType typeOf(List<SchemaField> schema, String column) {
        if (schema == null) {
            return null;
        }
        for (SchemaField field : schema) {
            if (field.name().equals(column)) {
                return field.dataType();
            }
        }
        return null;
    }

    /** The column rows are routed on, or {@code null} when unsharded. */
    String column() {
        return column;
    }

    /** Returns a key such that rows with equal keys route to the same shard. */
    Object shardKey(JsonNode row) {
        switch (mode) {
            case UNSHARDED:
                return SINGLE_SHARD;
            case IDENTITY:
                return valueKey(row.get(column));
            case BUCKET:
                JsonNode value = row.get(column);
                Integer bucket = bucketOf(value);
                return bucket != null ? bucket : valueKey(value);
            default:
                throw new IllegalStateException("Unhandled mode " + mode);
        }
    }

    private static String valueKey(JsonNode value) {
        return value == null || value.isNull() ? "null" : "v:" + value;
    }

    /** Lance's bucket index for {@code value}, or {@code null} if it cannot be computed here. */
    Integer bucketOf(JsonNode value) {
        if (value == null || value.isNull()) {
            // Lance hashes a null routing value to the seed itself.
            return bucket(MURMUR3_SEED);
        }
        if (columnType == null) {
            return null;
        }
        if (columnType instanceof DataType.Boolean && value.isBoolean()) {
            return bucket(hashInt(value.booleanValue() ? 1 : 0));
        }
        if (columnType instanceof DataType.Int32 && value.canConvertToInt() && value.isIntegralNumber()) {
            return bucket(hashInt(value.intValue()));
        }
        if (columnType instanceof DataType.Int64 && value.canConvertToLong() && value.isIntegralNumber()) {
            return bucket(hashLong(value.longValue()));
        }
        if (columnType instanceof DataType.Float32 && value.isNumber()) {
            return bucket(hashInt(canonicalFloatBits(value.floatValue())));
        }
        if (columnType instanceof DataType.Float64 && value.isNumber()) {
            return bucket(hashLong(canonicalDoubleBits(value.doubleValue())));
        }
        if (columnType instanceof DataType.Utf8 && value.isTextual()) {
            return bucket(hashBytes(value.textValue().getBytes(StandardCharsets.UTF_8)));
        }
        return null;
    }

    private int bucket(int hash) {
        return (hash & Integer.MAX_VALUE) % numBuckets;
    }

    // --- Murmur3 x86 32-bit, byte-for-byte as in lance::dataset::mem_wal::sharding ---------------

    static int hashInt(int value) {
        return fmix(mixH1(MURMUR3_SEED, mixK1(value)), 4);
    }

    static int hashLong(long value) {
        int h1 = mixH1(MURMUR3_SEED, mixK1((int) value));
        h1 = mixH1(h1, mixK1((int) (value >> 32)));
        return fmix(h1, 8);
    }

    static int hashBytes(byte[] bytes) {
        int h1 = MURMUR3_SEED;
        int fullChunksLen = bytes.length - (bytes.length % 4);
        for (int i = 0; i < fullChunksLen; i += 4) {
            int k1 = (bytes[i] & 0xff)
                    | (bytes[i + 1] & 0xff) << 8
                    | (bytes[i + 2] & 0xff) << 16
                    | (bytes[i + 3] & 0xff) << 24;
            h1 = mixH1(h1, mixK1(k1));
        }
        for (int i = fullChunksLen; i < bytes.length; i++) {
            // Sign-extended, as Lance (and Guava/Iceberg) do.
            h1 = mixH1(h1, mixK1(bytes[i]));
        }
        return fmix(h1, bytes.length);
    }

    private static int mixK1(int k1) {
        k1 *= 0xcc9e2d51;
        k1 = Integer.rotateLeft(k1, 15);
        return k1 * 0x1b873593;
    }

    private static int mixH1(int h1, int k1) {
        h1 ^= k1;
        h1 = Integer.rotateLeft(h1, 13);
        return h1 * 5 + 0xe6546b64;
    }

    private static int fmix(int h1, int length) {
        h1 ^= length;
        h1 ^= h1 >>> 16;
        h1 *= 0x85ebca6b;
        h1 ^= h1 >>> 13;
        h1 *= 0xc2b2ae35;
        return h1 ^ (h1 >>> 16);
    }

    private static int canonicalFloatBits(float value) {
        if (value == 0.0f) {
            return 0;
        }
        if (Float.isNaN(value)) {
            return 0x7fc00000;
        }
        return Float.floatToRawIntBits(value);
    }

    private static long canonicalDoubleBits(double value) {
        if (value == 0.0d) {
            return 0L;
        }
        if (Double.isNaN(value)) {
            return 0x7ff8000000000000L;
        }
        return Double.doubleToRawLongBits(value);
    }
}
