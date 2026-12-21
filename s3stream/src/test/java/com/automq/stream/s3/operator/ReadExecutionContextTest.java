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

package com.automq.stream.s3.operator;

import com.automq.stream.s3.metrics.operations.S3ReadPurpose;
import com.automq.stream.s3.metrics.operations.S3RequestSource;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("S3Unit")
@Timeout(15)
class ReadExecutionContextTest {
    /** Produce clients progress while replay dispatch, callbacks or timers are blocked. */
    @ParameterizedTest
    @EnumSource(Stage.class)
    void sharedWorkersDoNotDelayProduceClient(Stage stage) throws Exception {
        ObjectStorage storage = storage((short) 1, ReadExecutionContext.SHARED);
        ObjectStorage produceStorage = storage((short) 1, ReadExecutionContext.ROUTER_PRODUCE);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<ByteBuf> replay = null;
        try {
            stage.executor(ReadExecutionContext.SHARED).execute(() -> stall(entered, release));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            replay = readReplay(storage);
            readRouterWal(produceStorage, false).get(5, TimeUnit.SECONDS).release();
            readRouterWal(produceStorage, true).get(5, TimeUnit.SECONDS).release();
            assertFalse(replay.isDone());
        } finally {
            release.countDown();
            if (replay != null) {
                replay.get(5, TimeUnit.SECONDS).release();
            }
            storage.close();
            produceStorage.close();
        }
    }

    /** A saturated replay semaphore and its blocked read executor leave produce admission independent. */
    @Test
    void replayAdmissionDoesNotDelayProduceClient() throws Exception {
        CountDownLatch replayDispatched = new CountDownLatch(1);
        CountDownLatch quotaBlocked = new CountDownLatch(1);
        AtomicInteger acquisitions = new AtomicInteger();
        CompletableFuture<Void> replayGate = new CompletableFuture<>();
        MemoryObjectStorage replayStorage = new MemoryObjectStorage(1) {
            @Override
            <T> CompletableFuture<T> acquireReadPermit(CompletableFuture<T> cf) {
                if (acquisitions.incrementAndGet() == 2) {
                    quotaBlocked.countDown();
                }
                return super.acquireReadPermit(cf);
            }

            @Override
            CompletableFuture<ByteBuf> doRangeRead(ReadOptions options, String path, long start, long end) {
                replayDispatched.countDown();
                return replayGate.thenCompose(ignored -> super.doRangeRead(options, path, start, end));
            }
        };
        ObjectStorage produceStorage = storage((short) 0, ReadExecutionContext.ROUTER_PRODUCE);
        CompletableFuture<ByteBuf> replay = null;
        CompletableFuture<ByteBuf> queuedReplay = null;
        try {
            replayStorage.write(new ObjectStorage.WriteOptions(), "key", Unpooled.wrappedBuffer(new byte[] {42}))
                .get(5, TimeUnit.SECONDS);
            replay = readReplay(replayStorage);
            assertTrue(replayDispatched.await(5, TimeUnit.SECONDS));
            // A fresh read cannot attach to the first GET and blocks this client's read executor on its quota.
            queuedReplay = replayStorage.rangeRead(new ObjectStorage.ReadOptions()
                .source(S3RequestSource.ROUTER_WAL).readPurpose(S3ReadPurpose.SNAPSHOT_REPLAY).freshRead(true), "key", 0, 1);
            assertTrue(quotaBlocked.await(5, TimeUnit.SECONDS));
            readRouterWal(produceStorage, false).get(5, TimeUnit.SECONDS).release();
            readRouterWal(produceStorage, true).get(5, TimeUnit.SECONDS).release();
            assertFalse(replay.isDone());
            assertFalse(queuedReplay.isDone());
        } finally {
            replayGate.complete(null);
            if (replay != null) {
                replay.get(5, TimeUnit.SECONDS).release();
            }
            if (queuedReplay != null) {
                queuedReplay.get(5, TimeUnit.SECONDS).release();
            }
            replayStorage.close();
            produceStorage.close();
        }
    }

    /** Stalled produce workers do not capture reads on the separate replay client. */
    @ParameterizedTest
    @EnumSource(Stage.class)
    void produceWorkersDoNotDelayReplayClient(Stage stage) throws Exception {
        ObjectStorage storage = storage((short) 1, ReadExecutionContext.ROUTER_PRODUCE);
        ObjectStorage replayStorage = storage((short) 1, ReadExecutionContext.SHARED);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<ByteBuf> produce = null;
        try {
            stage.executor(ReadExecutionContext.ROUTER_PRODUCE).execute(() -> stall(entered, release));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            produce = readRouterWal(storage, false);
            readReplay(replayStorage).get(5, TimeUnit.SECONDS).release();
            assertFalse(produce.isDone());
        } finally {
            release.countDown();
            if (produce != null) {
                produce.get(5, TimeUnit.SECONDS).release();
            }
            storage.close();
            replayStorage.close();
        }
    }

    /** Stalled foreground or compaction workers leave router produce GETs and the other workload running. */
    @ParameterizedTest
    @MethodSource("isolatedWorkerStages")
    void blockedIsolatedWorkDoesNotDelayOtherReads(ReadExecutionContext context, Stage stage) throws Exception {
        ObjectStorage isolatedStorage = storage((short) 1, context);
        ObjectStorage routerWal = storage((short) 2, ReadExecutionContext.SHARED);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ObjectStorage otherStorage = storage((short) 3, context == ReadExecutionContext.BACKGROUND
            ? ReadExecutionContext.BLOCK_CACHE : ReadExecutionContext.BACKGROUND);
        CompletableFuture<ByteBuf> isolatedRead = null;
        try {
            stage.executor(context).execute(() -> stall(entered, release));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            isolatedRead = read(isolatedStorage, false);
            read(otherStorage, false).get(5, TimeUnit.SECONDS).release();
            ByteBuf walResult = readRouterWal(routerWal, false).get(5, TimeUnit.SECONDS);
            try {
                assertEquals(42, walResult.readByte());
                assertFalse(isolatedRead.isDone());
            } finally {
                walResult.release();
            }
        } finally {
            release.countDown();
            if (isolatedRead != null) {
                isolatedRead.get(5, TimeUnit.SECONDS).release();
            }
            isolatedStorage.close();
            routerWal.close();
            otherStorage.close();
        }
    }

    /** Fresh GETs bypass batching but retain the configured callback isolation from shared WAL reads. */
    @ParameterizedTest
    @EnumSource(value = ReadExecutionContext.class, names = {"BLOCK_CACHE", "BACKGROUND", "ROUTER_PRODUCE"})
    void freshReadsKeepTheirCallbackIsolation(ReadExecutionContext context) throws Exception {
        ObjectStorage isolatedStorage = storage((short) 1, context);
        ObjectStorage routerWal = storage((short) 2, ReadExecutionContext.SHARED);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<ByteBuf> isolatedRead = null;
        try {
            context.callbacks().execute(() -> stall(entered, release));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            isolatedRead = read(isolatedStorage, true);
            readRouterWal(routerWal, true).get(5, TimeUnit.SECONDS).release();
            assertFalse(isolatedRead.isDone());
        } finally {
            release.countDown();
            if (isolatedRead != null) {
                isolatedRead.get(5, TimeUnit.SECONDS).release();
            }
            isolatedStorage.close();
            routerWal.close();
        }
    }

    /** Closing from an isolated read continuation leaves the borrowed context usable by another client. */
    @ParameterizedTest
    @EnumSource(value = ReadExecutionContext.class, names = {"BLOCK_CACHE", "BACKGROUND", "ROUTER_PRODUCE"})
    void closingFromIsolatedCallbackPreservesContext(ReadExecutionContext context) throws Exception {
        ObjectStorage first = storage((short) 1, context);
        ObjectStorage second = storage((short) 2, context);
        try {
            CompletableFuture<ByteBuf> read = read(first, false);
            CompletableFuture<Void> closed = read.thenAccept(data -> {
                data.release();
                first.close();
            });
            closed.get(5, TimeUnit.SECONDS);
            CompletableFuture<ByteBuf> next = read(second, false);
            next.get(5, TimeUnit.SECONDS).release();
        } finally {
            first.close();
            second.close();
        }
    }

    /** Slow synchronous continuations on isolated workers cannot hold up shared WAL reads. */
    @ParameterizedTest
    @EnumSource(value = ReadExecutionContext.class, names = {"BLOCK_CACHE", "BACKGROUND", "ROUTER_PRODUCE"})
    void slowContinuationDoesNotDelayRouterWalRead(ReadExecutionContext context) throws Exception {
        ObjectStorage isolatedStorage = storage((short) 1, context);
        ObjectStorage routerWal = storage((short) 2, ReadExecutionContext.SHARED);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Void> continuation = new CompletableFuture<>();
        try {
            // Queue registration before dispatch so the continuation runs on the completing worker.
            context.eventLoop().submit(() -> {
                CompletableFuture<ByteBuf> data = read(isolatedStorage, false);
                data.thenAccept(buf -> {
                    buf.release();
                    assertTrue(Thread.currentThread().getName().endsWith("-read-callback"));
                    stall(entered, release);
                }).whenComplete((ignored, error) -> {
                    if (error == null) {
                        continuation.complete(null);
                    } else {
                        continuation.completeExceptionally(error);
                    }
                });
            }).get(5, TimeUnit.SECONDS);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            readRouterWal(routerWal, false).get(5, TimeUnit.SECONDS).release();
        } finally {
            release.countDown();
            continuation.get(5, TimeUnit.SECONDS);
            isolatedStorage.close();
            routerWal.close();
        }
    }

    private static Stream<Arguments> isolatedWorkerStages() {
        return Stream.of(ReadExecutionContext.BLOCK_CACHE, ReadExecutionContext.BACKGROUND)
            .flatMap(context -> Stream.of(Stage.values()).map(stage -> Arguments.of(context, stage)));
    }

    private static ObjectStorage storage(short bucket, ReadExecutionContext context) throws Exception {
        ObjectStorage storage = ObjectStorageFactory.instance().builder(BucketURI.parse(bucket + "@mem://test"))
            .readExecutionContext(context).build();
        storage.write(new ObjectStorage.WriteOptions(), "key", Unpooled.wrappedBuffer(new byte[] {42}))
            .get(5, TimeUnit.SECONDS);
        return storage;
    }

    private static CompletableFuture<ByteBuf> read(ObjectStorage storage, boolean fresh) {
        return storage.rangeRead(new ObjectStorage.ReadOptions().bucket(storage.bucketId())
            .freshRead(fresh), "key", 0, 1);
    }

    private static CompletableFuture<ByteBuf> readRouterWal(ObjectStorage storage, boolean fresh) {
        return storage.rangeRead(new ObjectStorage.ReadOptions().bucket(storage.bucketId())
            .source(S3RequestSource.ROUTER_WAL).readPurpose(S3ReadPurpose.ROUTER_PRODUCE).freshRead(fresh), "key", 0, 1);
    }

    private static CompletableFuture<ByteBuf> readReplay(ObjectStorage storage) {
        return storage.rangeRead(new ObjectStorage.ReadOptions().bucket(storage.bucketId())
            .source(S3RequestSource.ROUTER_WAL).readPurpose(S3ReadPurpose.SNAPSHOT_REPLAY), "key", 0, 1);
    }

    private static void stall(CountDownLatch entered, CountDownLatch release) {
        entered.countDown();
        try {
            if (!release.await(10, TimeUnit.SECONDS)) {
                throw new AssertionError("Timed out waiting to release the isolated read worker");
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError(ex);
        }
    }

    private enum Stage {
        DISPATCH,
        CALLBACK,
        TIMER;

        Executor executor(ReadExecutionContext context) {
            switch (this) {
                case DISPATCH:
                    return context.eventLoop();
                case CALLBACK:
                    return context.callbacks();
                default:
                    return context.scheduler();
            }
        }
    }
}
