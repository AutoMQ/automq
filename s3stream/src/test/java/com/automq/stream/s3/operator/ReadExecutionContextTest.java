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

import com.automq.stream.s3.metrics.operations.S3RequestSource;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("S3Unit")
@Timeout(15)
class ReadExecutionContextTest {
    /** Stalled block-cache dispatch, timers or callbacks leave router WAL GETs and delivery running. */
    @ParameterizedTest
    @EnumSource(Stage.class)
    void blockedBlockCacheWorkDoesNotDelayRouterWalReads(Stage stage) throws Exception {
        ObjectStorage blockCache = storage((short) 1, ReadExecutionContext.BLOCK_CACHE);
        ObjectStorage routerWal = storage((short) 2, ReadExecutionContext.SHARED);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<ByteBuf> blockRead = null;
        try {
            stage.executor().execute(() -> stall(entered, release));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            blockRead = read(blockCache, false);
            ByteBuf walResult = read(routerWal, false).get(5, TimeUnit.SECONDS);
            try {
                assertEquals(42, walResult.readByte());
                assertFalse(blockRead.isDone());
            } finally {
                walResult.release();
            }
        } finally {
            release.countDown();
            if (blockRead != null) {
                blockRead.get(5, TimeUnit.SECONDS).release();
            }
            blockCache.close();
            routerWal.close();
        }
    }

    /** Fresh GETs bypass batching but still deliver on the block-cache callback thread. */
    @Test
    void freshBlockCacheReadsKeepTheirCallbackIsolation() throws Exception {
        ObjectStorage blockCache = storage((short) 1, ReadExecutionContext.BLOCK_CACHE);
        ObjectStorage routerWal = storage((short) 2, ReadExecutionContext.SHARED);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<ByteBuf> blockRead = null;
        try {
            ReadExecutionContext.BLOCK_CACHE.callbacks().execute(() -> stall(entered, release));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            blockRead = read(blockCache, true);
            read(routerWal, true).get(5, TimeUnit.SECONDS).release();
            assertFalse(blockRead.isDone());
        } finally {
            release.countDown();
            if (blockRead != null) {
                blockRead.get(5, TimeUnit.SECONDS).release();
            }
            blockCache.close();
            routerWal.close();
        }
    }

    /** Closing from an isolated read continuation leaves the borrowed context usable by another client. */
    @Test
    void closingFromBlockCacheCallbackPreservesContext() throws Exception {
        ObjectStorage first = storage((short) 1, ReadExecutionContext.BLOCK_CACHE);
        ObjectStorage second = storage((short) 2, ReadExecutionContext.BLOCK_CACHE);
        try {
            CompletableFuture<Void> closed = read(first, false).thenAccept(data -> {
                data.release();
                first.close();
            });
            closed.get(5, TimeUnit.SECONDS);
            read(second, false).get(5, TimeUnit.SECONDS).release();
        } finally {
            first.close();
            second.close();
        }
    }

    /** A slow synchronous continuation after a data GET cannot hold up a router WAL completion. */
    @Test
    void slowBlockCacheContinuationDoesNotDelayRouterWalRead() throws Exception {
        ObjectStorage blockCache = storage((short) 1, ReadExecutionContext.BLOCK_CACHE);
        ObjectStorage routerWal = storage((short) 2, ReadExecutionContext.SHARED);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Void> continuation = new CompletableFuture<>();
        try {
            // Queue registration before dispatch so the continuation runs on the completing worker.
            ReadExecutionContext.BLOCK_CACHE.eventLoop().submit(() -> {
                CompletableFuture<ByteBuf> data = read(blockCache, false);
                data.thenAccept(buf -> {
                    buf.release();
                    assertTrue(Thread.currentThread().getName().startsWith("s3-block-cache-read-callback"));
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
            read(routerWal, false).get(5, TimeUnit.SECONDS).release();
        } finally {
            release.countDown();
            continuation.get(5, TimeUnit.SECONDS);
            blockCache.close();
            routerWal.close();
        }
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
            .source(S3RequestSource.ROUTER_WAL).freshRead(fresh), "key", 0, 1);
    }

    private static void stall(CountDownLatch entered, CountDownLatch release) {
        entered.countDown();
        try {
            if (!release.await(10, TimeUnit.SECONDS)) {
                throw new AssertionError("Timed out waiting to release the block-cache worker");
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

        Executor executor() {
            switch (this) {
                case DISPATCH:
                    return ReadExecutionContext.BLOCK_CACHE.eventLoop();
                case CALLBACK:
                    return ReadExecutionContext.BLOCK_CACHE.callbacks();
                default:
                    return ReadExecutionContext.BLOCK_CACHE.scheduler();
            }
        }
    }
}
