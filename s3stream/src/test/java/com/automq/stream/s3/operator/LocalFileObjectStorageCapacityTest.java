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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("S3Unit")
class LocalFileObjectStorageCapacityTest {
    @TempDir
    Path directory;

    private LocalFileObjectStorage objectStorage;

    @BeforeEach
    void setup() {
        objectStorage = new LocalFileObjectStorage(BucketURI.parse("-2@file://" + directory));
    }

    @AfterEach
    void cleanup() {
        objectStorage.close();
    }

    /**
     * Writes that fit the remaining capacity, including an owned empty buffer, require no deletion to proceed.
     */
    @ParameterizedTest(name = "availableBytes={0}, writeBytes={1}")
    @CsvSource({"4, 4", "0, 0", "5, 4"})
    void testWriteFitsRemainingCapacity(int availableBytes, int writeBytes) throws Exception {
        byte[] payload = new byte[writeBytes];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i + 1);
        }
        ByteBuf input = Unpooled.buffer(Math.max(writeBytes, 1)).writeBytes(payload);
        objectStorage.availableSpace.set(availableBytes);
        CompletableFuture<ObjectStorage.WriteResult> future = objectStorage.write(new ObjectStorage.WriteOptions(), "record", input);
        try {
            assertTrue(objectStorage.waitingTasks.isEmpty(), "A write that fits must not enter the capacity queue");
            future.get(5, TimeUnit.SECONDS);
            assertEquals(availableBytes - writeBytes, objectStorage.availableSpace.get());
            assertEquals(0, input.refCnt());
            assertContents("record", payload);
        } finally {
            finishPendingWrite(future);
        }
    }

    /**
     * An oversized write stays queued until deleting a real object provides the missing capacity.
     */
    @Test
    void testInsufficientCapacityWaitsForDeletion() throws Exception {
        Files.write(directory.resolve("data/credit"), new byte[] {1});
        byte[] payload = new byte[] {1, 2, 3, 4};
        ByteBuf input = Unpooled.wrappedBuffer(payload);
        objectStorage.availableSpace.set(3);
        CompletableFuture<ObjectStorage.WriteResult> future = objectStorage.write(new ObjectStorage.WriteOptions(), "record", input);
        try {
            assertFalse(future.isDone());
            assertEquals(1, objectStorage.waitingTasks.size());
            assertEquals(3, objectStorage.availableSpace.get());
            assertEquals(1, input.refCnt());

            objectStorage.delete(List.of(new ObjectStorage.ObjectPath(objectStorage.bucketId(), "credit"))).get(5, TimeUnit.SECONDS);

            future.get(5, TimeUnit.SECONDS);
            assertTrue(objectStorage.waitingTasks.isEmpty());
            assertEquals(0, objectStorage.availableSpace.get());
            assertEquals(0, input.refCnt());
            assertContents("record", payload);
        } finally {
            finishPendingWrite(future);
        }
    }

    private void assertContents(String key, byte[] expected) throws Exception {
        ByteBuf data = objectStorage.rangeRead(new ObjectStorage.ReadOptions(), key, 0, ObjectStorage.RANGE_READ_TO_END)
            .get(5, TimeUnit.SECONDS);
        try {
            byte[] actual = new byte[data.readableBytes()];
            data.readBytes(actual);
            assertArrayEquals(expected, actual);
        } finally {
            data.release();
        }
    }

    private void finishPendingWrite(CompletableFuture<?> future) throws Exception {
        if (!future.isDone()) {
            Files.write(directory.resolve("data/cleanup-credit"), new byte[8]);
            objectStorage.delete(List.of(new ObjectStorage.ObjectPath(objectStorage.bucketId(), "cleanup-credit")))
                .get(5, TimeUnit.SECONDS);
        }
        future.get(5, TimeUnit.SECONDS);
    }
}
