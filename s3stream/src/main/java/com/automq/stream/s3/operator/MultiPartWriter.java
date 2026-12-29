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
import com.automq.stream.s3.metadata.S3ObjectMetadata;
import com.automq.stream.s3.metrics.S3ObjectMetrics;
import com.automq.stream.s3.metrics.TimerUtil;
import com.automq.stream.s3.network.ThrottleStrategy;
import com.automq.stream.s3.operator.ObjectStorage.ReadOptions;
import com.automq.stream.utils.FutureUtil;

import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;

public class MultiPartWriter implements Writer {
    private static final long MAX_MERGE_WRITE_SIZE = 32L * 1024 * 1024;
    private static final long CROSS_BUCKET_COPY_CHUNK_SIZE = 32L * 1024 * 1024;
    final CompletableFuture<String> uploadIdCf = new CompletableFuture<>();
    private final ObjectStorage operator;
    private final String path;
    private final ObjectStorage.WriteOptions writeOptions;
    private final List<CompletableFuture<ObjectStorage.ObjectStorageCompletedPart>> parts = new LinkedList<>();
    private final AtomicInteger nextPartNumber = new AtomicInteger(1);
    /**
     * The minPartSize represents the minimum size of a part for a multipart object.
     */
    private final long minPartSize;
    private final long maxMergeWriteSize;
    private final TimerUtil timerUtil = new TimerUtil();
    private final AtomicLong totalWriteSize = new AtomicLong(0L);
    private String uploadId;
    private CompletableFuture<Void> closeCf;
    private volatile CompletableFuture<Void> releaseCf;
    private ObjectPart objectPart = null;

    public MultiPartWriter(ObjectStorage.WriteOptions writeOptions, ObjectStorage operator, String path,
        long minPartSize) {
        this(writeOptions, operator, path, minPartSize, MAX_MERGE_WRITE_SIZE);
    }

    public MultiPartWriter(ObjectStorage.WriteOptions writeOptions, ObjectStorage operator, String path,
        long minPartSize, long maxMergeWriteSize) {
        if (minPartSize <= 0 || minPartSize > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Multipart minimum size must fit in a single buffer: " + minPartSize);
        }
        this.writeOptions = writeOptions;
        this.operator = operator;
        this.path = path;
        this.minPartSize = minPartSize;
        this.maxMergeWriteSize = Math.max(minPartSize, Math.min(maxMergeWriteSize, Integer.MAX_VALUE));
        init();
    }

    private void init() {
        FutureUtil.propagate(
            operator.createMultipartUpload(writeOptions, path).thenApply(uploadId -> {
                this.uploadId = uploadId;
                return uploadId;
            }),
            uploadIdCf
        );
    }

    @Override
    public CompletableFuture<Void> write(ByteBuf data) {
        if (releaseCf != null) {
            data.release();
            return failedAfterRelease();
        }
        totalWriteSize.addAndGet(data.readableBytes());

        CompletableFuture<Void> prefixCf = CompletableFuture.completedFuture(null);
        if (objectPart != null && objectPart.size() + data.readableBytes() > Integer.MAX_VALUE) {
            // Fill a short pending part before flushing; non-final parts must meet the minimum size.
            if (objectPart.size() < minPartSize) {
                int prefixSize = (int) (minPartSize - objectPart.size());
                objectPart.write(data.readRetainedSlice(prefixSize));
                prefixCf = objectPart.getFuture();
            }
            ObjectPart previous = objectPart;
            uploadCurrentPart();
            if (releaseCf != null) {
                data.release();
                return previous.getFuture().thenCompose(nil -> failedAfterRelease());
            }
        }
        if (objectPart == null) {
            objectPart = new ObjectPart(writeOptions.throttleStrategy());
        }
        ObjectPart objectPart = this.objectPart;

        objectPart.write(data);
        if (objectPart.size() > maxMergeWriteSize || objectPart.size() == Integer.MAX_VALUE) {
            uploadCurrentPart();
        }
        return CompletableFuture.allOf(prefixCf, objectPart.getFuture());
    }

    private CompletableFuture<Void> failedAfterRelease() {
        return CompletableFuture.failedFuture(new IllegalStateException("Multipart writer released"));
    }

    @Override
    public void copyOnWrite() {
        if (objectPart != null) {
            objectPart.copyOnWrite();
        }
    }

    @Override
    public boolean hasBatchingPart() {
        return objectPart != null;
    }

    @Override
    public void copyWrite(S3ObjectMetadata sourceObjectMateData, long start, long end) {
        if (sourceObjectMateData.bucket() != writeOptions.bucketId()
            || !operator.supportsUploadPartCopy(writeOptions.bucketId())) {
            crossBucketCopyWrite(sourceObjectMateData, start, end);
            return;
        }
        long nextStart = start;
        while (releaseCf == null) {
            long currentEnd = Math.min(nextStart + Writer.MAX_PART_SIZE, end);
            copyWrite0(sourceObjectMateData, nextStart, currentEnd);
            nextStart = currentEnd;
            if (currentEnd == end) {
                break;
            }
        }
    }

    private void crossBucketCopyWrite(S3ObjectMetadata sourceObjectMateData, long start, long end) {
        long nextStart = start;
        while (releaseCf == null && nextStart < end) {
            if (objectPart == null) {
                objectPart = new ObjectPart(writeOptions.throttleStrategy());
            }
            long chunkSize = Math.min(CROSS_BUCKET_COPY_CHUNK_SIZE, Integer.MAX_VALUE - objectPart.size());
            long currentEnd = Math.min(nextStart + chunkSize, end);
            objectPart.readAndWrite(sourceObjectMateData, nextStart, currentEnd);
            if (objectPart.size() > minPartSize || objectPart.size() == Integer.MAX_VALUE) {
                uploadCurrentPart();
            }
            nextStart = currentEnd;
        }
    }

    public void copyWrite0(S3ObjectMetadata sourceObjectMateData, long start, long end) {
        if (releaseCf != null) {
            return;
        }
        long targetSize = end - start;
        if (objectPart == null) {
            if (targetSize < minPartSize) {
                this.objectPart = new ObjectPart(writeOptions.throttleStrategy());
                objectPart.readAndWrite(sourceObjectMateData, start, end);
            } else {
                new CopyObjectPart(sourceObjectMateData.key(), start, end);
            }
        } else {
            if (objectPart.size() + targetSize > maxMergeWriteSize) {
                long readAndWriteCopyEnd = start + Math.max(0, minPartSize - objectPart.size());
                if (readAndWriteCopyEnd > start) {
                    objectPart.readAndWrite(sourceObjectMateData, start, readAndWriteCopyEnd);
                }
                uploadCurrentPart();
                copyWrite0(sourceObjectMateData, readAndWriteCopyEnd, end);
            } else {
                objectPart.readAndWrite(sourceObjectMateData, start, end);
                if (objectPart.size() > minPartSize || objectPart.size() == Integer.MAX_VALUE) {
                    uploadCurrentPart();
                }
            }
        }
    }

    private void uploadCurrentPart() {
        // Upload may synchronously invoke a failure callback that calls release().
        ObjectPart part = this.objectPart;
        this.objectPart = null;
        part.upload();
    }

    @Override
    public CompletableFuture<Void> close() {
        if (closeCf != null) {
            return closeCf;
        }

        if (releaseCf != null) {
            return releaseCf.thenCompose(nil -> failedAfterRelease());
        }
        closeCf = new CompletableFuture<>();
        if (objectPart != null) {
            // force upload the last part which can be smaller than minPartSize.
            uploadCurrentPart();
        }

        S3ObjectMetrics.recordReadyCloseStage(timerUtil.elapsedAs(TimeUnit.NANOSECONDS));
        CompletableFuture<Void> uploadDoneCf = uploadIdCf.thenCompose(uploadId -> CompletableFuture.allOf(parts.toArray(new CompletableFuture[0])));
        FutureUtil.propagate(uploadDoneCf.thenCompose(nil -> operator.completeMultipartUpload(writeOptions, path, uploadId, genCompleteParts())), closeCf);
        closeCf.whenComplete((nil, ex) -> {
            S3ObjectMetrics.recordTotalStage(timerUtil.elapsedAs(TimeUnit.NANOSECONDS));
            S3ObjectMetrics.recordObject();
        });
        return closeCf;
    }

    @Override
    public CompletableFuture<Void> release() {
        synchronized (this) {
            if (releaseCf != null) {
                return releaseCf.copy();
            }
            releaseCf = new CompletableFuture<>();
        }
        ObjectPart pending = objectPart;
        objectPart = null;
        List<CompletableFuture<ObjectStorage.ObjectStorageCompletedPart>> submitted = pending == null
            ? parts : parts.subList(0, parts.size() - 1);
        CompletableFuture<Void> uploads = CompletableFuture.allOf(submitted.toArray(new CompletableFuture[0]));
        CompletableFuture<Void> cleanup = pending == null ? uploads : CompletableFuture.allOf(uploads, pending.discard());
        FutureUtil.propagate(cleanup, releaseCf);
        return releaseCf.copy();
    }

    @Override
    public short bucketId() {
        return writeOptions.bucketId();
    }

    private List<ObjectStorage.ObjectStorageCompletedPart> genCompleteParts() {
        return this.parts.stream().map(cf -> {
            try {
                return cf.get();
            } catch (Throwable e) {
                // won't happen.
                throw new RuntimeException(e);
            }
        }).collect(Collectors.toList());
    }

    class ObjectPart {
        private final int partNumber = nextPartNumber.getAndIncrement();
        private final CompletableFuture<ObjectStorage.ObjectStorageCompletedPart> partCf = new CompletableFuture<>();
        private final ThrottleStrategy throttleStrategy;
        private CompositeByteBuf partBuf = ByteBufAlloc.compositeByteBuffer();
        private CompletableFuture<Void> lastRangeReadCf = CompletableFuture.completedFuture(null);
        private long size;
        private volatile boolean discarded;

        public ObjectPart(ThrottleStrategy throttleStrategy) {
            this.throttleStrategy = throttleStrategy;
            parts.add(partCf);
        }

        public void write(ByteBuf data) {
            size += data.readableBytes();
            // ensure addComponent happen before following write or copyWrite.
            this.lastRangeReadCf = lastRangeReadCf.handle((nil, ex) -> {
                if (ex != null) {
                    data.release();
                    throw new CompletionException(ex);
                }
                partBuf.addComponent(true, data);
                return null;
            });
        }

        public void copyOnWrite() {
            int size = partBuf.readableBytes();
            if (size > 0) {
                ByteBuf buf = ByteBufAlloc.byteBuffer(size, writeOptions.allocType());
                buf.writeBytes(partBuf.duplicate());
                CompositeByteBuf copy = ByteBufAlloc.compositeByteBuffer().addComponent(true, buf);
                this.partBuf.release();
                this.partBuf = copy;
            }
        }

        public void readAndWrite(S3ObjectMetadata s3ObjectMetadata, long start, long end) {
            size += end - start;
            // TODO: parallel read and sequence add.
            this.lastRangeReadCf = lastRangeReadCf
                .thenCompose(nil -> {
                    if (discarded) {
                        return CompletableFuture.completedFuture(null);
                    }
                    return operator.rangeRead(
                        new ReadOptions().throttleStrategy(throttleStrategy).bucket(s3ObjectMetadata.bucket()),
                        s3ObjectMetadata.key(), start, end)
                        .thenAccept(buf -> partBuf.addComponent(true, buf));
                });
        }

        public void upload() {
            this.lastRangeReadCf.whenComplete((nil, ex) -> {
                if (ex != null) {
                    partBuf.release();
                    partCf.completeExceptionally(ex);
                } else {
                    upload0();
                }
            });
        }

        private void upload0() {
            TimerUtil timerUtil = new TimerUtil();
            FutureUtil.propagate(uploadIdCf.whenComplete((uploadId, ex) -> {
                if (ex != null) {
                    partBuf.release();
                }
            }).thenCompose(uploadId -> operator.uploadPart(writeOptions, path, uploadId, partNumber, partBuf)), partCf);
            partCf.whenComplete((nil, ex) -> {
                S3ObjectMetrics.recordUploadPartStage(timerUtil.elapsedAs(TimeUnit.NANOSECONDS));
            });
        }

        public long size() {
            return size;
        }

        public CompletableFuture<Void> getFuture() {
            return partCf.thenApply(nil -> null);
        }

        private CompletableFuture<Void> discard() {
            discarded = true;
            return lastRangeReadCf.whenComplete((nil, ex) -> {
                partBuf.release();
                partCf.completeExceptionally(ex == null ? new IllegalStateException("Multipart writer released") : ex);
            });
        }
    }

    class CopyObjectPart {
        private final CompletableFuture<ObjectStorage.ObjectStorageCompletedPart> partCf = new CompletableFuture<>();

        public CopyObjectPart(String sourcePath, long start, long end) {
            int partNumber = nextPartNumber.getAndIncrement();
            parts.add(partCf);
            FutureUtil.propagate(uploadIdCf.thenCompose(uploadId -> operator.uploadPartCopy(writeOptions, sourcePath, path, start, end, uploadId, partNumber)), partCf);
        }

        public CompletableFuture<Void> getFuture() {
            return partCf.thenApply(nil -> null);
        }
    }
}
