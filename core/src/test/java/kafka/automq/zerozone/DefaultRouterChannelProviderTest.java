/*
 * Copyright 2026, AutoMQ HK Limited.
 *
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package kafka.automq.zerozone;

import kafka.automq.AutoMQConfig;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

import com.automq.stream.s3.metrics.operations.S3RequestSource;
import com.automq.stream.s3.operator.BucketURI;
import com.automq.stream.s3.operator.ObjectStorage;
import com.automq.stream.s3.operator.ObjectStorageFactory;
import com.automq.stream.s3.operator.ReadExecutionContext;
import com.automq.stream.s3.wal.OpenMode;
import com.automq.stream.s3.wal.impl.object.ObjectWALConfig;
import com.automq.stream.s3.wal.impl.object.ObjectWALReadCache;
import com.automq.stream.s3.wal.impl.object.ObjectWALService;
import com.automq.stream.utils.IdURI;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Verifies the configuration passed to router WALs without starting storage or background writers.
 */
@Tag("S3Unit")
public class DefaultRouterChannelProviderTest {
    /**
     * Explicit URI settings reach both the local writer and remote readers, including the shard layout.
     */
    @Test
    public void testReadWriteChannelUsesURIOptions() {
        BucketURI bucket = BucketURI.parse("7@s3://router/prefix?region=us-west-2&endpoint=https://example.com"
            + "&batchInterval=100&maxBytesInBatch=16777216&maxInflightUploadCount=100"
            + "&maxUnflushedBytes=536870912&readaheadDataSize=2097152&secretKey=test-secret&version=1");
        List<ObjectWALConfig> configs = channelConfigs(bucket);
        ObjectWALConfig writer = configs.get(0);

        assertEquals(100, writer.batchInterval());
        assertEquals(16 * 1024 * 1024L, writer.maxBytesInBatch());
        assertEquals(100, writer.maxInflightUploadCount());
        assertEquals(512 * 1024 * 1024L, writer.maxUnflushedBytes());
        assertEquals(2 * 1024 * 1024, writer.readaheadDataSize());
        assertEquals(7, writer.bucketId());
        assertEquals(42, writer.nodeId());
        assertEquals(123L, writer.epoch());
        assertEquals("cluster", writer.clusterId());
        assertEquals("rc", writer.type());
        assertEquals(S3RequestSource.ROUTER_WAL, writer.source());
        assertEquals(OpenMode.READ_WRITE, writer.openMode());
        assertEquals("test-secret", IdURI.parse(writer.uri()).extensionString("secretKey"));
        assertFalse(writer.toString().contains("test-secret"));
        assertEquals(1, writer.version());
        assertFalse(writer.order());

        ObjectWALConfig reader = configs.get(1);
        assertEquals(OpenMode.READ_ONLY, reader.openMode());
        assertEquals(S3RequestSource.ROUTER_WAL, reader.source());
        assertEquals(43, reader.nodeId());
        assertEquals(writer.uri(), reader.uri());
        assertEquals(1, reader.version());
        assertEquals(writer.readaheadDataSize(), reader.readaheadDataSize());
    }

    /**
     * Missing tuning options retain the existing writer defaults, including the batch and upload limits.
     */
    @Test
    public void testReadWriteChannelKeepsDefaults() {
        assertDefaults(channelConfigs(BucketURI.parse("7@s3://router?region=us-west-2")).get(0));
    }

    /**
     * Ambiguous tuning values fail through the shared WAL parser before a writer is constructed.
     */
    @Test
    public void testDuplicateTuningOptionFailsBeforeOpeningStorage() {
        DefaultRouterChannelProvider provider = new DefaultRouterChannelProvider(42, 123,
            List.of(BucketURI.parse("7@s3://router?batchInterval=100&batchInterval=200")), "cluster", true);
        try (MockedConstruction<ObjectWALService> wals = mockConstruction(ObjectWALService.class)) {
            assertThrows(IllegalArgumentException.class, provider::channel);
            assertEquals(0, wals.constructed().size());
        }
    }

    /** Every bucket gets a writer and remote reader, and URI options are retained for each writer. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testMultipleBuckets(boolean enabled) {
        List<BucketURI> buckets = List.of(BucketURI.parse("0@s3://a?batchInterval=100&version=1"),
            BucketURI.parse("1@s3://b?batchInterval=200&mode=r&version=0"));
        DefaultRouterChannelProvider provider = spy(new DefaultRouterChannelProvider(42, 123, buckets, "cluster", enabled));
        buckets.forEach(bucket -> doReturn(mock(ObjectStorage.class)).when(provider).objectStorage(bucket));
        List<ObjectWALConfig> configs = new ArrayList<>();
        List<ObjectWALReadCache> caches = new ArrayList<>();
        try (MockedConstruction<ObjectWALService> wals = mockConstruction(ObjectWALService.class,
            (wal, context) -> {
                configs.add((ObjectWALConfig) context.arguments().get(2));
                assertEquals(false, context.arguments().get(3));
                caches.add((ObjectWALReadCache) context.arguments().get(4));
                assertEquals(true, ((ObjectWALConfig) context.arguments().get(2)).manualMode());
            })) {
            provider.channel();
            provider.readOnlyChannel(43);
            assertEquals(4, wals.constructed().size());
            caches.forEach(cache -> {
                if (enabled) {
                    assertNotNull(cache);
                    assertSame(caches.get(0), cache);
                } else {
                    assertNull(cache);
                }
            });
            configs.forEach(config -> assertEquals(S3RequestSource.ROUTER_WAL, config.source()));
            assertEquals(100, configs.get(0).batchInterval());
            assertEquals(200, configs.get(1).batchInterval());
            assertEquals(0, configs.get(0).bucketId());
            assertEquals(1, configs.get(1).bucketId());
            assertEquals(OpenMode.READ_ONLY, configs.get(2).openMode());
            assertEquals(OpenMode.READ_ONLY, configs.get(3).openMode());
            assertEquals(0, configs.get(2).bucketId());
            assertEquals(1, configs.get(3).bucketId());
            assertEquals(1, configs.get(0).version());
            assertEquals(0, configs.get(1).version());
            assertEquals(OpenMode.READ_ONLY, configs.get(1).openMode());
            assertEquals(1, configs.get(2).version());
            assertEquals(0, configs.get(3).version());
            provider.close();
            if (!enabled) {
                return;
            }
            ObjectStorage storage = mock(ObjectStorage.class);
            ObjectStorage.ReadOptions options = new ObjectStorage.ReadOptions();
            when(storage.rangeRead(options, "closed", 0, 1))
                .thenReturn(CompletableFuture.completedFuture(Unpooled.buffer(1).writeByte(1)));
            ByteBuf result = caches.get(0).read(storage, options, "closed", 0, 1).join();
            assertEquals(1, result.readableBytes());
            result.release();
            verify(storage).rangeRead(options, "closed", 0, 1);
        }
    }

    /**
     * Produce readers for local and remote nodes reuse clients only within their bucket and workload.
     * Each reader is read-only, borrows a dedicated loop, and retains URI options and cache ownership.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testProduceChannelIsolationAndClose(boolean cacheEnabled) throws Exception {
        List<BucketURI> buckets = List.of(BucketURI.parse("0@router-isolation-test://a?version=1"),
            BucketURI.parse("1@router-isolation-test://b?mode=r&version=0"));
        Map<Short, List<ObjectStorage>> clients = new HashMap<>();
        Map<ObjectStorage, ReadExecutionContext> contexts = new HashMap<>();
        ObjectStorageFactory.instance().registerProtocolHandler("router-isolation-test", builder -> {
            ObjectStorage storage = mock(ObjectStorage.class);
            when(storage.bucketId()).thenReturn(builder.bucket().bucketId());
            clients.computeIfAbsent(builder.bucket().bucketId(), id -> new ArrayList<>()).add(storage);
            contexts.put(storage, builder.readExecutionContext());
            return storage;
        });
        DefaultRouterChannelProvider provider = new DefaultRouterChannelProvider(42, 123, buckets, "cluster", cacheEnabled);
        List<ObjectWALConfig> configs = new ArrayList<>();
        List<ObjectStorage> storages = new ArrayList<>();
        List<ObjectWALReadCache> caches = new ArrayList<>();
        try (MockedConstruction<ObjectWALService> wals = mockConstruction(ObjectWALService.class, (wal, context) -> {
            storages.add((ObjectStorage) context.arguments().get(1));
            configs.add((ObjectWALConfig) context.arguments().get(2));
            assertEquals(false, context.arguments().get(3));
            caches.add((ObjectWALReadCache) context.arguments().get(4));
        })) {
            try {
                RouterChannel writer = provider.channel();
                RouterChannel replay = provider.readOnlyChannel(43);
                RouterChannel produce = provider.readOnlyChannel(43, true);
                RouterChannel localProduce = provider.readOnlyChannel(42, true);
                assertSame(writer, provider.readOnlyChannel(42));
                assertSame(writer, provider.readOnlyChannel(42, false));
                assertSame(replay, provider.readOnlyChannel(43, false));
                assertSame(produce, provider.readOnlyChannel(43, true));
                assertSame(localProduce, provider.readOnlyChannel(42, true));
                assertNotSame(replay, produce);
                assertNotSame(writer, localProduce);
                assertEquals(8, wals.constructed().size());
                assertEquals(4, contexts.size());
                for (int bucket = 0; bucket < 2; bucket++) {
                    assertEquals(2, clients.get((short) bucket).size());
                    assertSame(storages.get(bucket), storages.get(bucket + 2));
                    assertSame(storages.get(bucket + 4), storages.get(bucket + 6));
                    assertNotSame(storages.get(bucket), storages.get(bucket + 4));
                    assertEquals(ReadExecutionContext.SHARED, contexts.get(storages.get(bucket)));
                    assertEquals(ReadExecutionContext.ROUTER_PRODUCE, contexts.get(storages.get(bucket + 4)));
                }
                for (int i = 0; i < configs.size(); i++) {
                    ObjectWALConfig config = configs.get(i);
                    assertEquals(S3RequestSource.ROUTER_WAL, config.source());
                    assertEquals(i % 2 == 0 ? 1 : 0, config.version());
                    if (i < 4) {
                        assertNull(config.readEventLoop());
                    } else {
                        assertEquals(OpenMode.READ_ONLY, config.openMode());
                        assertTrue(config.readEventLoop().getName().startsWith("ROUTER_PRODUCE_WAL_READER_"));
                        assertSame(configs.get(i - i % 2).readEventLoop(), config.readEventLoop());
                    }
                    if (cacheEnabled) {
                        assertNotNull(caches.get(i));
                        assertSame(caches.get(0), caches.get(i));
                    } else {
                        assertNull(caches.get(i));
                    }
                }
            } finally {
                provider.close();
            }
            for (ObjectWALService wal : wals.constructed()) {
                verify(wal, times(1)).shutdownGracefully();
            }
            for (ObjectStorage storage : contexts.keySet()) {
                verify(storage, times(1)).close();
            }
            // Closing a provider never shuts down process-owned read loops borrowed by other WALs.
            configs.get(4).readEventLoop().submit(() -> { }).get(5, TimeUnit.SECONDS);
        }
    }

    /** The cache defaults to disabled, accepts explicit enabling, and rejects invalid boolean settings. */
    @Test
    public void testReaderCacheConfiguration() {
        ConfigDef configDef = new ConfigDef();
        AutoMQConfig.define(configDef);
        String key = AutoMQConfig.ZONE_ROUTER_READER_CACHE_ENABLED_CONFIG;
        assertEquals(false, configDef.parse(Map.of()).get(key));
        assertEquals(true, configDef.parse(Map.of(key, "true")).get(key));
        assertEquals(false, configDef.parse(Map.of(key, "false")).get(key));
        assertThrows(ConfigException.class, () -> configDef.parse(Map.of(key, "invalid")));
    }

    private static List<ObjectWALConfig> channelConfigs(BucketURI bucket) {
        DefaultRouterChannelProvider provider = spy(new DefaultRouterChannelProvider(42, 123, List.of(bucket), "cluster", true));
        doReturn(mock(ObjectStorage.class)).when(provider).objectStorage(bucket);
        List<ObjectWALConfig> configs = new ArrayList<>();
        try (MockedConstruction<ObjectWALService> wals = mockConstruction(ObjectWALService.class,
            (wal, context) -> configs.add((ObjectWALConfig) context.arguments().get(2)))) {
            RouterChannel writer = provider.channel();
            assertSame(writer, provider.channel());
            assertSame(writer, provider.readOnlyChannel(42));
            RouterChannel reader = provider.readOnlyChannel(43);
            assertSame(reader, provider.readOnlyChannel(43));
            assertEquals(2, wals.constructed().size());
        }
        return configs;
    }

    private static void assertDefaults(ObjectWALConfig config) {
        assertEquals(250, config.batchInterval());
        assertEquals(8 * 1024 * 1024L, config.maxBytesInBatch());
        assertEquals(50, config.maxInflightUploadCount());
        assertEquals(1024 * 1024 * 1024L, config.maxUnflushedBytes());
        assertEquals(100 * 1024 * 1024, config.readaheadDataSize());
        assertEquals(0, config.version());
    }
}
