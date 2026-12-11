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
import com.automq.stream.s3.metadata.S3ObjectMetadata;
import com.automq.stream.s3.metrics.operations.S3Operation;
import com.automq.stream.s3.network.NetworkBandwidthLimiter;
import com.automq.stream.s3.network.test.RecordTestNetworkBandwidthLimiter;
import com.automq.stream.utils.FutureUtil;
import com.automq.stream.utils.Threads;

import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;

public class MemoryObjectStorage extends AbstractObjectStorage {
    private final Map<String, ByteBuf> storage = new ConcurrentHashMap<>();
    private final Set<String> deleteObjectKeys = new ConcurrentSkipListSet<>();
    private long delay = 0;
    private final short bucketId;

    public MemoryObjectStorage(boolean manualMergeRead, short bucketId) {
        this(manualMergeRead, bucketId, ReadExecutionContext.SHARED);
    }

    /** Creates in-memory storage using the same read execution context selection as S3 clients. */
    MemoryObjectStorage(boolean manualMergeRead, short bucketId, ReadExecutionContext readExecutionContext) {
        super(BucketURI.parse(bucketId + "@s3://b"),
            new RecordTestNetworkBandwidthLimiter(), new RecordTestNetworkBandwidthLimiter(),
            50, 0, true, false, manualMergeRead, "memory", readExecutionContext);
        this.bucketId = bucketId;
    }

    public MemoryObjectStorage(int concurrencyCount) {
        super(BucketURI.parse(0 + "@s3://b"),
            new RecordTestNetworkBandwidthLimiter(), new RecordTestNetworkBandwidthLimiter(),
            concurrencyCount, 0, true, false, false, "memory");
        this.bucketId = 0;
    }

    public MemoryObjectStorage(short bucketId) {
        this(false, bucketId);
    }

    public MemoryObjectStorage() {
        this(false, (short) 0);
    }

    public MemoryObjectStorage(boolean manualMergeRead) {
        this(manualMergeRead, (short) 0);
    }

    @Override
    CompletableFuture<ByteBuf> doRangeRead(ReadOptions options, String path, long start, long end) {
        ByteBuf value = storage.get(path);
        if (value == null) {
            return FutureUtil.failedFuture(new ObjectNotExistException("object not exist"));
        }
        int length = end != -1L ? (int) (end - start) : (int) (value.readableBytes() - start);
        ByteBuf rst = value.retainedSlice(value.readerIndex() + (int) start, length);
        CompositeByteBuf buf = ByteBufAlloc.compositeByteBuffer();
        buf.addComponent(true, rst);
        if (delay == 0) {
            return CompletableFuture.completedFuture(buf);
        } else {
            CompletableFuture<ByteBuf> cf = new CompletableFuture<>();
            Threads.COMMON_SCHEDULER.schedule(() -> cf.complete(buf), delay, TimeUnit.MILLISECONDS);
            return cf;
        }
    }

    @Override
    CompletableFuture<Void> doWrite(WriteOptions options, String path, ByteBuf data) {
        if (data == null) {
            return FutureUtil.failedFuture(new IllegalArgumentException("data to write cannot be null"));
        }
        ByteBuf buf = Unpooled.buffer(data.readableBytes());
        buf.writeBytes(data.duplicate());
        storage.put(path, buf);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    CompletableFuture<Void> doCopy(String sourceBucket, String sourcePath, String destinationPath) {
        if (!bucketURI.bucket().equals(sourceBucket)) {
            return FutureUtil.failedFuture(new IllegalArgumentException("Memory copy requires one bucket"));
        }
        ByteBuf source = storage.get(sourcePath);
        if (source == null) {
            return FutureUtil.failedFuture(new ObjectNotExistException("object not exist"));
        }
        ByteBuf copy = Unpooled.buffer(source.readableBytes());
        copy.writeBytes(source.duplicate());
        ByteBuf previous = storage.put(destinationPath, copy);
        if (previous != null) {
            previous.release();
        }
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public boolean readinessCheck() {
        return true;
    }

    @Override
    public Writer writer(WriteOptions writeOptions, String path) {
        ByteBuf buf = Unpooled.buffer();
        storage.put(path, buf);
        return new Writer() {
            @Override
            public CompletableFuture<Void> write(ByteBuf part) {
                buf.writeBytes(part);
                // Release the part after write
                part.release();
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public void copyOnWrite() {

            }

            @Override
            public boolean hasBatchingPart() {
                return false;
            }

            @Override
            public void copyWrite(S3ObjectMetadata s3ObjectMetadata, long start, long end) {
                ByteBuf source = storage.get(s3ObjectMetadata.key());
                if (source == null) {
                    throw new IllegalArgumentException("object not exist");
                }
                buf.writeBytes(source.slice(source.readerIndex() + (int) start, (int) (end - start)));
            }

            @Override
            public CompletableFuture<Void> close() {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<Void> release() {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public short bucketId() {
                return bucketId;
            }
        };
    }

    @Override
    CompletableFuture<String> doCreateMultipartUpload(WriteOptions options, String path) {
        return FutureUtil.failedFuture(new UnsupportedOperationException());
    }

    @Override
    CompletableFuture<ObjectStorageCompletedPart> doUploadPart(WriteOptions options, String path, String uploadId,
        int partNumber, ByteBuf part) {
        return FutureUtil.failedFuture(new UnsupportedOperationException());
    }

    @Override
    CompletableFuture<ObjectStorageCompletedPart> doUploadPartCopy(WriteOptions options, String sourcePath, String path,
        long start, long end, String uploadId, int partNumber) {
        return FutureUtil.failedFuture(new UnsupportedOperationException());
    }

    @Override
    CompletableFuture<Void> doCompleteMultipartUpload(WriteOptions options, String path, String uploadId,
        List<ObjectStorageCompletedPart> parts) {
        return FutureUtil.failedFuture(new UnsupportedOperationException());
    }

    @Override
    CompletableFuture<Void> doDeleteObjects(List<String> objectKeys) {
        for (String objectKey : objectKeys) {
            if (storage.containsKey(objectKey)) {
                storage.remove(objectKey);
                deleteObjectKeys.add(objectKey);
            }
        }

        return CompletableFuture.completedFuture(null);
    }

    public Set<String> getDeleteObjectKeys() {
        return this.deleteObjectKeys;
    }

    @Override
    Pair<RetryStrategy, Throwable> toRetryStrategyAndCause(Throwable ex, S3Operation operation) {
        Throwable cause = FutureUtil.cause(ex);
        RetryStrategy strategy = (cause instanceof UnsupportedOperationException || cause instanceof IllegalArgumentException || cause instanceof ObjectNotExistException)
            ? RetryStrategy.ABORT : RetryStrategy.RETRY;
        return Pair.of(strategy, cause);
    }

    @Override
    void doClose() {
        storage.clear();
    }

    @Override
    CompletableFuture<List<ObjectInfo>> doList(ListOptions options) {
        java.util.stream.Stream<Map.Entry<String, ByteBuf>> stream = storage.entrySet().stream()
            .filter(entry -> entry.getKey().startsWith(options.prefix()))
            .filter(entry -> options.startAfter() == null || entry.getKey().compareTo(options.startAfter()) > 0)
            .sorted(Map.Entry.comparingByKey());
        if (options.maxKeys() != ListOptions.UNLIMITED) {
            stream = stream.limit(options.maxKeys());
        }
        return CompletableFuture.completedFuture(stream
            .map(entry -> new ObjectInfo(bucketId, entry.getKey(), 0L, entry.getValue().readableBytes()))
            .collect(Collectors.toList()));
    }

    @Override
    protected <T> boolean bucketCheck(int bucketId, CompletableFuture<T> cf) {
        return true;
    }

    public ByteBuf get() {
        if (storage.size() != 1) {
            throw new IllegalStateException("expect only one object in storage");
        }
        return storage.values().iterator().next();
    }

    public boolean contains(String path) {
        return storage.containsKey(path);
    }

    public void setDelay(long delay) {
        this.delay = delay;
    }

    public NetworkBandwidthLimiter getNetworkInboundBandwidthLimiter() {
        return this.networkInboundBandwidthLimiter;
    }

    public NetworkBandwidthLimiter getNetworkOutboundBandwidthLimiter() {
        return this.networkOutboundBandwidthLimiter;
    }
}
