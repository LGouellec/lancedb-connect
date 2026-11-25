package com.lancedb.connect;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lancedb.uniffi.DataType;
import com.lancedb.uniffi.RteSharding;
import com.lancedb.uniffi.SchemaField;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * Pins {@link RteShardRouter}'s bucket hash to the values Lance's own tests pin
 * ({@code lance::dataset::mem_wal::sharding} and {@code lancedb::table::merge::lsm}), so a row is
 * always grouped with the rows Lance routes to the same bucket.
 */
class RteShardRouterTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static JsonNode row(String json) throws Exception {
        return MAPPER.readTree(json);
    }

    private static RteShardRouter bucketRouter(DataType type, int numBuckets) {
        return RteShardRouter.forSpec(
                new RteSharding.Bucket("id", numBuckets), List.of(new SchemaField("id", type, false)));
    }

    @Test
    void murmur3MatchesIcebergForLongs() {
        // From the Iceberg spec's "Appendix B: 32-bit Hash Requirements". (Strings are not
        // checked against Iceberg: Lance mixes each trailing byte separately, unlike Iceberg.)
        assertEquals(2017239379, RteShardRouter.hashLong(34L));
    }

    @Test
    void int32BucketsMatchLance() throws Exception {
        RteShardRouter router = bucketRouter(new DataType.Int32(), 8);
        assertEquals(2, router.shardKey(row("{\"id\": 1}")));
        assertEquals(7, router.shardKey(row("{\"id\": 2}")));
        assertEquals(0, router.shardKey(row("{\"id\": null}")));
        assertEquals(1, router.shardKey(row("{\"id\": 3}")));
    }

    @Test
    void utf8BucketsMatchLance() throws Exception {
        RteShardRouter router = bucketRouter(new DataType.Utf8(), 8);
        assertEquals(1, router.shardKey(row("{\"id\": \"a\"}")));
        assertEquals(5, router.shardKey(row("{\"id\": \"b\"}")));
        assertEquals(0, router.shardKey(row("{}")));
    }

    @Test
    void otherScalarBucketsMatchLance() throws Exception {
        assertEquals(2, bucketRouter(new DataType.Boolean(), 8).shardKey(row("{\"id\": true}")));
        assertEquals(0, bucketRouter(new DataType.Float32(), 8).shardKey(row("{\"id\": 1.25}")));
        assertEquals(0, bucketRouter(new DataType.Float64(), 8).shardKey(row("{\"id\": 1.25}")));
    }

    @Test
    void int64HashesAsLongNotAsInt() throws Exception {
        assertEquals(
                (RteShardRouter.hashLong(1L) & Integer.MAX_VALUE) % 1024,
                bucketRouter(new DataType.Int64(), 1024).shardKey(row("{\"id\": 1}")));
        assertNotEquals(RteShardRouter.hashLong(1L), RteShardRouter.hashInt(1));
    }

    @Test
    void unknownColumnTypeFallsBackToGroupingByValue() throws Exception {
        RteShardRouter router = RteShardRouter.forSpec(new RteSharding.Bucket("id", 8), null);
        assertEquals(router.shardKey(row("{\"id\": 5}")), router.shardKey(row("{\"id\": 5}")));
        assertNotEquals(router.shardKey(row("{\"id\": 5}")), router.shardKey(row("{\"id\": 6}")));
    }

    @Test
    void identityAndUnshardedKeys() throws Exception {
        RteShardRouter identity = RteShardRouter.forSpec(new RteSharding.Identity("tenant"), null);
        assertEquals(
                identity.shardKey(row("{\"tenant\": \"x\", \"id\": 1}")),
                identity.shardKey(row("{\"tenant\": \"x\", \"id\": 2}")));
        assertNotEquals(
                identity.shardKey(row("{\"tenant\": \"x\"}")), identity.shardKey(row("{\"tenant\": \"y\"}")));

        RteShardRouter unsharded = RteShardRouter.forSpec(new RteSharding.Unsharded(), null);
        assertEquals(unsharded.shardKey(row("{\"id\": 1}")), unsharded.shardKey(row("{\"id\": 2}")));
    }
}
