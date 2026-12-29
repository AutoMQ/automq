/*
 * Copyright 2025, AutoMQ HK Limited.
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

import com.automq.stream.s3.ByteBufAlloc;
import com.automq.stream.s3.exceptions.ObjectNotExistException;
import com.automq.stream.s3.metadata.ObjectUtils;
import com.automq.stream.utils.FutureUtil;
import com.automq.stream.utils.IdURI;
import com.automq.stream.utils.Utils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

@Tag("S3Unit")
public class LocalFileObjectStorageTest {

    LocalFileObjectStorage objectStorage;
    String base = "/tmp/automq_test/localfilestoragetest";

    @BeforeEach
    public void setup() {
        objectStorage = new LocalFileObjectStorage(BucketURI.parse("-2@file://" + base));
    }

    @AfterEach
    public void cleanup() throws IOException {
        Utils.delete(Path.of(base));
    }

    @Test
    public void testReadWrite() throws ExecutionException, InterruptedException {
        String key = ObjectUtils.genKey(0, 100);
        Writer writer = objectStorage.writer(new ObjectStorage.WriteOptions(), key);
        writer.write(Unpooled.wrappedBuffer("hello ".getBytes(StandardCharsets.UTF_8)));
        byte[] bytes = "world".getBytes(StandardCharsets.UTF_8);
        ByteBuf buf = ByteBufAlloc.byteBuffer(bytes.length);
        buf.writeBytes(bytes);
        writer.write(buf);
        writer.close().get();
        assertEquals(0, buf.refCnt());

        buf = objectStorage.rangeRead(new ObjectStorage.ReadOptions(), key, 0, -1L).get();
        assertEquals("hello world", substr(buf, 0, buf.readableBytes()));
        assertEquals("hello", substr(buf, 0, 5));

        objectStorage.delete(List.of(new ObjectStorage.ObjectInfo(objectStorage.bucketId(), key, 0, 0))).get();

        Throwable exception = null;
        try {
            objectStorage.rangeRead(new ObjectStorage.ReadOptions(), key, 0, -1L).get();
        } catch (Throwable e) {
            exception = FutureUtil.cause(e);
        }
        assertEquals(ObjectNotExistException.class, Optional.ofNullable(exception).map(Throwable::getClass).orElse(null));
    }

    /** Closing a local writer releases every opened channel, including when its atomic directory already exists. */
    @ParameterizedTest(name = "atomicDirectoryExists={0}")
    @ValueSource(booleans = {false, true})
    public void testWriterClosesAllFileChannels(boolean atomicDirectoryExists, @TempDir Path directory) throws Exception {
        LocalFileObjectStorage storage = new LocalFileObjectStorage(BucketURI.parse(
            new IdURI(LocalFileObjectStorage.BUCKET_ID, "file", directory.toString(), Collections.emptyMap())));
        storage.availableSpace.set(1024);
        if (atomicDirectoryExists) {
            Files.createDirectories(directory.resolve("atomic"));
        }
        List<FileChannel> openedChannels = new ArrayList<>();
        ByteBuf data = Unpooled.wrappedBuffer("payload".getBytes(StandardCharsets.UTF_8));
        try {
            Writer writer;
            try (MockedStatic<FileChannel> channels = mockStatic(FileChannel.class, CALLS_REAL_METHODS)) {
                channels.when(() -> FileChannel.open(any(Path.class), any(OpenOption[].class))).thenAnswer(invocation -> {
                    FileChannel result = (FileChannel) invocation.callRealMethod();
                    openedChannels.add(result);
                    return result;
                });
                writer = storage.writer(new ObjectStorage.WriteOptions(), "nested/object");
            }
            assertFalse(openedChannels.isEmpty());
            writer.write(data).get(5, TimeUnit.SECONDS);
            writer.close().get(5, TimeUnit.SECONDS);
            writer.release().get(5, TimeUnit.SECONDS);
            assertEquals(0, data.refCnt());

            ByteBuf read = storage.rangeRead(new ObjectStorage.ReadOptions(), "nested/object", 0, -1L)
                .get(5, TimeUnit.SECONDS);
            try {
                assertEquals("payload", read.toString(StandardCharsets.UTF_8));
            } finally {
                read.release();
            }
            await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                for (FileChannel each : openedChannels) {
                    assertFalse(each.isOpen());
                }
            });
        } finally {
            for (FileChannel each : openedChannels) {
                each.close();
            }
            if (data.refCnt() > 0) {
                data.release();
            }
            storage.close();
        }
    }

    /** An opening failure reaches the write future unchanged and releases the caller's input buffer. */
    @Test
    public void testWriterOpenFailureReleasesInput(@TempDir Path directory) {
        LocalFileObjectStorage storage = new LocalFileObjectStorage(BucketURI.parse(
            new IdURI(LocalFileObjectStorage.BUCKET_ID, "file", directory.toString(), Collections.emptyMap())));
        IOException failure = new IOException("open failed");
        ByteBuf data = Unpooled.wrappedBuffer(new byte[] {1});
        try {
            Writer writer;
            try (MockedStatic<FileChannel> channels = mockStatic(FileChannel.class, CALLS_REAL_METHODS)) {
                channels.when(() -> FileChannel.open(any(Path.class), any(OpenOption[].class))).thenThrow(failure);
                writer = storage.writer(new ObjectStorage.WriteOptions(), "object");
            }
            CompletableFuture<Void> write = writer.write(data);

            CompletionException exception = assertThrows(CompletionException.class, write::join);
            assertSame(failure, FutureUtil.cause(exception));
            assertEquals(0, data.refCnt());
        } finally {
            if (data.refCnt() > 0) {
                data.release();
            }
            storage.close();
        }
    }

    @Test
    public void testList() throws ExecutionException, InterruptedException {
        objectStorage.write(new ObjectStorage.WriteOptions(), "abc/def/100", Unpooled.wrappedBuffer("hello world".getBytes(StandardCharsets.UTF_8))).get();
        objectStorage.write(new ObjectStorage.WriteOptions(), "abc/def/101", Unpooled.wrappedBuffer("hello world1".getBytes(StandardCharsets.UTF_8))).get();
        objectStorage.write(new ObjectStorage.WriteOptions(), "abc/deg/102", Unpooled.wrappedBuffer("hello world2".getBytes(StandardCharsets.UTF_8))).get();

        assertEquals(
            List.of("abc/def/100", "abc/def/101", "abc/deg/102"),
            objectStorage.list("").get().stream().map(ObjectStorage.ObjectPath::key).sorted().collect(Collectors.toList())
        );
        assertEquals(
            List.of("abc/def/100", "abc/def/101"),
            objectStorage.list("abc/def").get().stream().map(ObjectStorage.ObjectPath::key).sorted().collect(Collectors.toList())
        );
        assertEquals(
            List.of("abc/def/100", "abc/def/101", "abc/deg/102"),
            objectStorage.list("abc/de").get().stream().map(ObjectStorage.ObjectPath::key).sorted().collect(Collectors.toList())
        );
        assertEquals(
            List.of("abc/def/100", "abc/def/101", "abc/deg/102"),
            objectStorage.list("ab").get().stream().map(ObjectStorage.ObjectPath::key).sorted().collect(Collectors.toList())
        );
        assertEquals(
            List.of("abc/def/100", "abc/def/101"),
            objectStorage.list("abc/def/").get().stream().map(ObjectStorage.ObjectPath::key).sorted().collect(Collectors.toList())
        );
        assertEquals(
            List.of("abc/def/100", "abc/def/101"),
            objectStorage.list("abc/def/1").get().stream().map(ObjectStorage.ObjectPath::key).sorted().collect(Collectors.toList())
        );
        assertEquals(
            Collections.emptyList(),
            objectStorage.list("abc/deh").get().stream().map(ObjectStorage.ObjectPath::key).sorted().collect(Collectors.toList())
        );
    }

    /**
     * Given local files in multiple prefixes, when listing with a cursor and bound, then results are isolated,
     * ordered, exclusive, and bounded.
     */
    @Test
    public void testOrderedBoundedList() throws Exception {
        for (String key : List.of("archive/1/005", "archive/1/001", "archive/2/002", "archive/1/003")) {
            objectStorage.write(ObjectStorage.WriteOptions.DEFAULT, key,
                Unpooled.wrappedBuffer(key.getBytes(StandardCharsets.UTF_8))).get();
        }

        List<String> keys = objectStorage.list(new ObjectStorage.ListOptions("archive/1/")
                .startAfter("archive/1/002")
                .maxKeys(2))
            .get().stream().map(ObjectStorage.ObjectPath::key).collect(Collectors.toList());

        assertEquals(List.of("archive/1/003", "archive/1/005"), keys);
        assertEquals(List.of(), objectStorage.list(new ObjectStorage.ListOptions("archive/1/").maxKeys(0)).get());
    }

    @Test
    public void testDiskFull() throws Throwable {
        objectStorage.availableSpace.set(10);
        String key = ObjectUtils.genKey(0, 100);
        objectStorage.write(new ObjectStorage.WriteOptions(), "abc/def/100", Unpooled.wrappedBuffer("hhhhhhhhh".getBytes(StandardCharsets.UTF_8))).get();
        CompletableFuture<?> w2 = objectStorage.write(new ObjectStorage.WriteOptions(), "abc/def/101", Unpooled.wrappedBuffer("h2".getBytes(StandardCharsets.UTF_8)));
        CompletableFuture<?> w3 = objectStorage.write(new ObjectStorage.WriteOptions(), "abc/def/102", Unpooled.wrappedBuffer("h3".getBytes(StandardCharsets.UTF_8)));
        assertEquals(2, objectStorage.waitingTasks.size());
        assertEquals(1, objectStorage.availableSpace.get());
        assertFalse(w2.isDone());
        assertFalse(w3.isDone());
        objectStorage.delete(List.of(new ObjectStorage.ObjectInfo(objectStorage.bucketId(), "abc/def/100", 0, 0))).get();
        w2.get(1, TimeUnit.SECONDS);
        w3.get(1, TimeUnit.SECONDS);
        assertEquals(0, objectStorage.waitingTasks.size());
        assertEquals(6, objectStorage.availableSpace.get());
    }

    private String substr(ByteBuf buf, int start, int end) {
        buf = buf.duplicate();
        byte[] bytes = new byte[end - start];
        buf.skipBytes(start);
        buf.readBytes(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

}
