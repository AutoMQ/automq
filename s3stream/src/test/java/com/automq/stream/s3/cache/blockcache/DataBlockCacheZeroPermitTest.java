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

package com.automq.stream.s3.cache.blockcache;

import com.automq.stream.s3.DataBlockIndex;
import com.automq.stream.s3.ObjectReader;
import com.automq.stream.s3.ObjectWriter;
import com.automq.stream.s3.metadata.S3ObjectMetadata;
import com.automq.stream.s3.metadata.S3ObjectType;
import com.automq.stream.s3.model.StreamRecordBatch;
import com.automq.stream.utils.FutureUtil;
import com.automq.stream.utils.MockTime;
import com.automq.stream.utils.threads.EventLoop;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Tag("S3Unit")
class DataBlockCacheZeroPermitTest {
    /**
     * A failed overdraft read must unblock another read at zero capacity while an unrelated full-budget read is pending.
     */
    @Test
    void testFailedReadResumesQueuedReadAtZeroPermits() {
        try (ReadFixture fixture = new ReadFixture()) {
            verify(fixture.reader, never()).read(any(), eq(fixture.queuedIndex));
            assertFalse(fixture.queued.isDone());
            assertEquals(-fixture.buffer.readableBytes(), fixture.cache.available());

            IllegalStateException failure = new IllegalStateException("overdraft read failed");
            fixture.overdraftRead.completeExceptionally(failure);
            fixture.runEvents();

            assertTrue(fixture.overdraft.isCompletedExceptionally());
            CompletionException exception = assertThrows(CompletionException.class, fixture.overdraft::join);
            assertSame(failure, FutureUtil.cause(exception));
            assertFalse(fixture.first.isDone());
            verify(fixture.reader).read(any(), eq(fixture.queuedIndex));
            fixture.queuedRead.complete(new ObjectReader.DataBlockGroup(fixture.buffer));
            fixture.runEvents();

            assertTrue(fixture.queued.isDone());
            DataBlock block = fixture.queued.join();
            List<StreamRecordBatch> records = block.getRecords(2, 3, 1024);
            try {
                assertEquals(1, records.size());
                assertEquals(2, records.get(0).getBaseOffset());
                ByteBuf payload = records.get(0).getPayload();
                byte[] actual = new byte[payload.readableBytes()];
                payload.readBytes(actual);
                assertArrayEquals(ReadFixture.PAYLOAD, actual);
            } finally {
                records.forEach(StreamRecordBatch::release);
            }
            assertFalse(fixture.first.isDone(), "The queued read must not depend on the first read completing");
            fixture.releaseQueuedBlock();
            assertEquals(0, fixture.buffer.refCnt());
        }
    }

    private static class ReadFixture implements AutoCloseable {
        private static final long STREAM_ID = 1;
        private static final byte[] PAYLOAD = new byte[] {4, 3, 2, 1};
        final Queue<Runnable> events = new ArrayDeque<>();
        final ObjectReader reader = mock(ObjectReader.class);
        final ByteBuf buffer = dataBlockBuffer();
        final CompletableFuture<ObjectReader.DataBlockGroup> firstRead = new CompletableFuture<>();
        final CompletableFuture<ObjectReader.DataBlockGroup> overdraftRead = new CompletableFuture<>();
        final CompletableFuture<ObjectReader.DataBlockGroup> queuedRead = new CompletableFuture<>();
        final DataBlockCache cache;
        final DataBlockIndex queuedIndex;
        final CompletableFuture<DataBlock> first;
        final CompletableFuture<DataBlock> overdraft;
        final CompletableFuture<DataBlock> queued;
        private boolean queuedBlockReleased;

        ReadFixture() {
            EventLoop eventLoop = mock(EventLoop.class);
            doAnswer(invocation -> {
                events.add(invocation.getArgument(0));
                return null;
            }).when(eventLoop).execute(any(Runnable.class));
            int blockSize = buffer.readableBytes();
            cache = new DataBlockCache(blockSize, new EventLoop[] {eventLoop}, new MockTime());
            DataBlockIndex firstIndex = new DataBlockIndex(STREAM_ID, 0, 1, 1, 0, blockSize);
            DataBlockIndex overdraftIndex = new DataBlockIndex(STREAM_ID, 1, 1, 1, blockSize, blockSize);
            queuedIndex = new DataBlockIndex(STREAM_ID, 2, 1, 1, 2L * blockSize, blockSize);
            when(reader.metadata()).thenReturn(new S3ObjectMetadata(9, 3L * blockSize, S3ObjectType.STREAM));
            when(reader.read(any(), eq(firstIndex))).thenReturn(firstRead);
            when(reader.read(any(), eq(overdraftIndex))).thenReturn(overdraftRead);
            when(reader.read(any(), eq(queuedIndex))).thenReturn(queuedRead);
            first = cache.getBlock(reader, firstIndex);
            overdraft = cache.getBlock(reader, overdraftIndex);
            queued = cache.getBlock(reader, queuedIndex);
            runEvents();
        }

        private static ByteBuf dataBlockBuffer() {
            StreamRecordBatch record = StreamRecordBatch.of(STREAM_ID, 3, 2, 1, Unpooled.wrappedBuffer(PAYLOAD),
                capacity -> Unpooled.buffer(capacity, capacity));
            try {
                return new ObjectWriter.DataBlock(STREAM_ID, List.of(record)).buffer();
            } finally {
                record.release();
            }
        }

        void runEvents() {
            while (!events.isEmpty()) {
                events.remove().run();
            }
        }

        void releaseQueuedBlock() {
            if (!queuedBlockReleased && queued.isDone() && !queued.isCompletedExceptionally()) {
                DataBlock block = queued.join();
                block.markUnread();
                block.markRead();
                block.release();
                queuedBlockReleased = true;
            }
        }

        @Override
        public void close() {
            firstRead.completeExceptionally(new IllegalStateException("Test cleanup"));
            overdraftRead.completeExceptionally(new IllegalStateException("Test cleanup"));
            runEvents();
            if (!queuedRead.isDone()) {
                queuedRead.complete(new ObjectReader.DataBlockGroup(buffer));
            }
            runEvents();
            releaseQueuedBlock();
            if (buffer.refCnt() > 0) {
                buffer.release(buffer.refCnt());
            }
        }
    }
}
