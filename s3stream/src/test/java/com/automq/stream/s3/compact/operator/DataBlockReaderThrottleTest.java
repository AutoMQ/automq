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

package com.automq.stream.s3.compact.operator;

import com.automq.stream.s3.StreamDataBlock;
import com.automq.stream.s3.metadata.S3ObjectMetadata;
import com.automq.stream.s3.metadata.S3ObjectType;
import com.automq.stream.s3.operator.ObjectStorage;
import com.automq.stream.utils.FutureUtil;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ScheduledExecutorService;

import io.github.bucket4j.Bucket;
import io.github.bucket4j.TimeMeter;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Verifies byte-based compaction throttling without advancing time or waiting for real refill tasks. */
@Tag("S3Unit")
class DataBlockReaderThrottleTest {
    private static final TimeMeter FROZEN_TIME = new TimeMeter() {
        @Override
        public long currentTimeNanos() {
            return 0;
        }

        @Override
        public boolean isWallClockBased() {
            return false;
        }
    };

    /** A read consumes its exclusive byte range and needs no refill when exactly that many tokens are available. */
    @ParameterizedTest(name = "start={0}, length={1}, capacity={2}")
    @CsvSource({"0, 1, 1", "7, 1, 2", "7, 240, 240", "19, 240, 480"})
    void testExclusiveRangeConsumesOnlyItsBytes(long start, int length, long capacity) {
        try (ReadFixture fixture = new ReadFixture(capacity, true)) {
            StreamDataBlock block = fixture.block(start, length);
            fixture.reader.readBlocks(List.of(block));

            assertPayload(block);
            assertEquals(capacity - length, fixture.bucket.getAvailableTokens());
            fixture.assertSourcesReleased();
            verifyNoInteractions(fixture.scheduler);
        }
    }

    /** Splitting one large block and batching adjacent blocks charge the sum of actual bytes, not range endpoints. */
    @ParameterizedTest(name = "splitLargeBlock={0}")
    @ValueSource(booleans = {true, false})
    void testBatchedReadsConsumeTotalBytes(boolean splitLargeBlock) {
        try (ReadFixture fixture = new ReadFixture(960, true)) {
            List<StreamDataBlock> blocks = splitLargeBlock
                ? List.of(fixture.block(7, 480))
                : List.of(fixture.block(7, 80), fixture.block(87, 160), fixture.block(247, 240));
            fixture.reader.readBlocks(blocks, 240);

            blocks.forEach(DataBlockReaderThrottleTest::assertPayload);
            assertEquals(480, fixture.bucket.getAvailableTokens());
            fixture.assertSourcesReleased();
            verifyNoInteractions(fixture.scheduler);
        }
    }

    /** Readers without a throttle preserve the same exclusive-range payload without consuming any budget. */
    @Test
    void testUnthrottledReadPreservesPayload() {
        try (ReadFixture fixture = new ReadFixture(1, false)) {
            StreamDataBlock block = fixture.block(7, 240);
            fixture.reader.readBlocks(List.of(block));

            assertPayload(block);
            assertEquals(1, fixture.bucket.getAvailableTokens());
            fixture.assertSourcesReleased();
            verifyNoInteractions(fixture.scheduler);
        }
    }

    /** Throttling does not hide the original storage failure or charge beyond the failed read's byte range. */
    @Test
    void testThrottledReadPreservesStorageFailure() {
        try (ReadFixture fixture = new ReadFixture(480, true)) {
            IllegalStateException failure = new IllegalStateException("storage read failed");
            doReturn(CompletableFuture.failedFuture(failure)).when(fixture.storage)
                .rangeRead(any(), anyString(), anyLong(), anyLong());
            StreamDataBlock block = fixture.block(7, 240);
            fixture.reader.readBlocks(List.of(block));

            assertTrue(block.getDataCf().isCompletedExceptionally());
            CompletionException exception = assertThrows(CompletionException.class, block.getDataCf()::join);
            assertSame(failure, FutureUtil.cause(exception));
            assertEquals(240, fixture.bucket.getAvailableTokens());
            verifyNoInteractions(fixture.scheduler);
        }
    }

    private static void assertPayload(StreamDataBlock block) {
        assertTrue(block.getDataCf().isDone(), "Available byte budget must not defer the read");
        ByteBuf data = block.getDataCf().join();
        assertEquals(block.getBlockSize(), data.readableBytes());
        for (int i = 0; i < block.getBlockSize(); i++) {
            assertEquals((byte) (block.getBlockStartPosition() + i), data.getByte(data.readerIndex() + i));
        }
    }

    private static final class ReadFixture implements AutoCloseable {
        private final ObjectStorage storage = mock(ObjectStorage.class);
        private final ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        private final List<ByteBuf> sources = new ArrayList<>();
        private final List<StreamDataBlock> blocks = new ArrayList<>();
        private final Bucket bucket;
        private final DataBlockReader reader;

        private ReadFixture(long capacity, boolean throttled) {
            bucket = Bucket.builder().withCustomTimePrecision(FROZEN_TIME)
                .addLimit(limit -> limit.capacity(capacity).refillIntervally(capacity, Duration.ofSeconds(1)))
                .build();
            S3ObjectMetadata metadata = new S3ObjectMetadata(1, 1024, S3ObjectType.STREAM_SET);
            reader = throttled ? new DataBlockReader(metadata, storage, bucket, scheduler) : new DataBlockReader(metadata, storage);
            when(storage.rangeRead(any(), anyString(), anyLong(), anyLong())).thenAnswer(invocation -> {
                long start = invocation.getArgument(2);
                long end = invocation.getArgument(3);
                byte[] bytes = new byte[Math.toIntExact(end - start)];
                for (int i = 0; i < bytes.length; i++) {
                    bytes[i] = (byte) (start + i);
                }
                ByteBuf data = Unpooled.wrappedBuffer(bytes);
                sources.add(data);
                return CompletableFuture.completedFuture(data);
            });
        }

        private StreamDataBlock block(long position, int size) {
            StreamDataBlock result = new StreamDataBlock(1, position, position + 1, 1, position, size, 1);
            blocks.add(result);
            return result;
        }

        private void assertSourcesReleased() {
            for (ByteBuf each : sources) {
                assertEquals(0, each.refCnt());
            }
        }

        @Override
        public void close() {
            for (StreamDataBlock each : blocks) {
                each.getDataCf().cancel(false);
                each.release();
            }
            for (ByteBuf each : sources) {
                if (each.refCnt() > 0) {
                    each.release();
                }
            }
        }
    }
}
