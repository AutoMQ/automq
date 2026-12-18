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

package com.automq.stream.s3.wal.impl.object;

import com.automq.stream.s3.metrics.operations.S3RequestSource;
import com.automq.stream.s3.wal.OpenMode;
import com.automq.stream.s3.wal.ReservationService;
import com.automq.stream.utils.IdURI;
import com.automq.stream.utils.threads.EventLoop;

import org.apache.commons.lang3.StringUtils;

import java.util.Objects;

public class ObjectWALConfig {
    private final String uri;
    private final ReservationService reservationService;
    private final long batchInterval;
    private final long maxBytesInBatch;
    private final long maxUnflushedBytes;
    private final int maxInflightUploadCount;
    private final int readaheadDataSize;
    private final String clusterId;
    private final int nodeId;
    private final long epoch;
    private final OpenMode openMode;
    private final short bucketId;
    private final String type;
    private final S3RequestSource source;
    private final boolean manualMode;
    private final boolean order;
    private final int version;
    private final EventLoop readEventLoop;

    public static Builder builder() {
        return new Builder();
    }

    public ObjectWALConfig(String uri, ReservationService reservationService, long batchInterval, long maxBytesInBatch,
        long maxUnflushedBytes, int maxInflightUploadCount,
        int readaheadDataSize, String clusterId, int nodeId, long epoch, OpenMode openMode, short bucketId,
        String type) {
        this.uri = uri;
        this.reservationService = reservationService;
        this.batchInterval = batchInterval;
        this.maxBytesInBatch = maxBytesInBatch;
        this.maxUnflushedBytes = maxUnflushedBytes;
        this.maxInflightUploadCount = maxInflightUploadCount;
        this.readaheadDataSize = readaheadDataSize;
        this.clusterId = clusterId;
        this.nodeId = nodeId;
        this.epoch = epoch;
        this.openMode = openMode;
        this.bucketId = bucketId;
        this.type = type;
        this.source = S3RequestSource.UNCLASSIFIED;
        this.manualMode = false;
        this.order = true;
        this.version = 0;
        this.readEventLoop = null;
    }

    private ObjectWALConfig(Builder builder) {
        this.uri = builder.uri;
        this.reservationService = builder.reservationService;
        this.batchInterval = builder.batchInterval;
        this.maxBytesInBatch = builder.maxBytesInBatch;
        this.maxUnflushedBytes = builder.maxUnflushedBytes;
        this.maxInflightUploadCount = builder.maxInflightUploadCount;
        this.readaheadDataSize = builder.readaheadDataSize;
        this.clusterId = builder.clusterId;
        this.nodeId = builder.nodeId;
        this.epoch = builder.epoch;
        this.openMode = builder.openMode;
        this.bucketId = builder.bucketId;
        this.type = builder.type;
        this.source = builder.source;
        this.manualMode = builder.manualMode;
        this.order = builder.order;
        this.version = builder.version;
        this.readEventLoop = builder.readEventLoop;
    }

    /** Returns the borrowed read loop, or null to use the shared loop selected by node ID. */
    public EventLoop readEventLoop() {
        return readEventLoop;
    }

    /** Returns the key layout version: 0 for legacy writes, or 1 for writes across 256 fixed shards. */
    public int version() {
        return version;
    }

    /** Returns whether callers control batching through explicit flushes instead of size or timer triggers. */
    public boolean manualMode() {
        return manualMode;
    }

    /** Returns whether append callbacks follow bulk submission order. */
    public boolean order() {
        return order;
    }

    public String uri() {
        return uri;
    }

    public ReservationService reservationService() {
        return this.reservationService;
    }

    public long batchInterval() {
        return batchInterval;
    }

    public long maxBytesInBatch() {
        return maxBytesInBatch;
    }

    public long maxUnflushedBytes() {
        return maxUnflushedBytes;
    }

    public int maxInflightUploadCount() {
        return maxInflightUploadCount;
    }

    public int readaheadDataSize() {
        return readaheadDataSize;
    }

    public String clusterId() {
        return clusterId;
    }

    public int nodeId() {
        return nodeId;
    }

    public long epoch() {
        return epoch;
    }

    public OpenMode openMode() {
        return openMode;
    }

    public short bucketId() {
        return bucketId;
    }

    /** Returns the metric ownership of this WAL, independently of its object-key type. */
    public S3RequestSource source() {
        return source;
    }

    public String type() {
        return type;
    }

    @Override
    public String toString() {
        return "ObjectWALConfig{" +
            "batchInterval=" + batchInterval +
            ", maxBytesInBatch=" + maxBytesInBatch +
            ", maxUnflushedBytes=" + maxUnflushedBytes +
            ", maxInflightUploadCount=" + maxInflightUploadCount +
            ", readaheadDataSize=" + readaheadDataSize +
            ", clusterId='" + clusterId + '\'' +
            ", nodeId=" + nodeId +
            ", epoch=" + epoch +
            ", openMode=" + openMode +
            ", bucketId=" + bucketId +
            ", type='" + type + '\'' +
            ", order=" + order +
            ", version=" + version +
            '}';
    }

    public static final class Builder {
        private String uri = "";
        private ReservationService reservationService = ReservationService.NOOP;
        private long batchInterval = 250; // 250ms
        private long maxBytesInBatch = 8 * 1024 * 1024L; // 8MB
        private long maxUnflushedBytes = 1024 * 1024 * 1024L; // 1GB
        private int maxInflightUploadCount = 50;
        private int readaheadDataSize = 100 * 1024 * 1024; // 100MiB
        private String clusterId;
        private int nodeId;
        private long epoch;
        private OpenMode openMode = OpenMode.READ_WRITE;
        private short bucketId;
        private String type = "";
        private S3RequestSource source = S3RequestSource.UNCLASSIFIED;
        private boolean manualMode;
        private boolean order = true;
        private int version;
        private EventLoop readEventLoop;

        private Builder() {
        }

        /**
         * Controls callback ordering across bulks (enabled by default). With ordering disabled, callers
         * must enforce any required record ordering and read acknowledged records by their returned offsets.
         * Recovery and confirmOffset expose only the contiguous prefix, so recovery after a crash can omit
         * acknowledged records beyond an unfinished earlier bulk. Flush still waits for all preceding bulks.
         */
        public Builder withOrder(boolean order) {
            this.order = order;
            return this;
        }

        public Builder withURI(IdURI uri) {
            this.uri = uri.toString();
            withBucketId(uri.id());

            String batchInterval = uri.extensionString("batchInterval");
            if (StringUtils.isNumeric(batchInterval)) {
                withBatchInterval(Long.parseLong(batchInterval));
            }
            String maxBytesInBatch = uri.extensionString("maxBytesInBatch");
            if (StringUtils.isNumeric(maxBytesInBatch)) {
                withMaxBytesInBatch(Long.parseLong(maxBytesInBatch));
            }
            String maxUnflushedBytes = uri.extensionString("maxUnflushedBytes");
            if (StringUtils.isNumeric(maxUnflushedBytes)) {
                withMaxUnflushedBytes(Long.parseLong(maxUnflushedBytes));
            }
            String maxInflightUploadCount = uri.extensionString("maxInflightUploadCount");
            if (StringUtils.isNumeric(maxInflightUploadCount)) {
                withMaxInflightUploadCount(Integer.parseInt(maxInflightUploadCount));
            }
            String readaheadDataSize = uri.extensionString("readaheadDataSize");
            if (StringUtils.isNumeric(readaheadDataSize)) {
                withReadaheadDataSize(Integer.parseInt(readaheadDataSize));
            }
            withVersion(Integer.parseInt(uri.extensionString("version", "0")));
            return this;
        }

        /**
         * Sets the key layout version: 0 (default) writes legacy keys; 1 writes keys across 256 fixed shards.
         * Both versions read both layouts, preferring their write layout and falling back only on not-found.
         * This version does not change the WAL object contents or record offset encoding.
         */
        public Builder withVersion(int version) {
            if (version != 0 && version != 1) {
                throw new IllegalArgumentException("WAL version must be 0 or 1");
            }
            this.version = version;
            return this;
        }

        public Builder withURI(String uri) {
            return withURI(IdURI.parse(uri));
        }

        public Builder withReservationService(ReservationService reservationService) {
            this.reservationService = reservationService;
            return this;
        }

        public Builder withBatchInterval(long batchInterval) {
            this.batchInterval = batchInterval;
            return this;
        }

        public Builder withMaxBytesInBatch(long maxBytesInBatch) {
            this.maxBytesInBatch = maxBytesInBatch;
            return this;
        }

        public Builder withMaxUnflushedBytes(long maxUnflushedBytes) {
            this.maxUnflushedBytes = maxUnflushedBytes;
            return this;
        }

        public Builder withMaxInflightUploadCount(int maxInflightUploadCount) {
            if (maxInflightUploadCount < 1) {
                maxInflightUploadCount = 1;
            }

            this.maxInflightUploadCount = maxInflightUploadCount;
            return this;
        }

        public Builder withReadaheadDataSize(int readaheadDataSize) {
            if (readaheadDataSize < 1) {
                readaheadDataSize = 1;
            }

            this.readaheadDataSize = readaheadDataSize;
            return this;
        }

        public Builder withClusterId(String clusterId) {
            this.clusterId = clusterId;
            return this;
        }

        public Builder withNodeId(int nodeId) {
            this.nodeId = nodeId;
            return this;
        }

        public Builder withEpoch(long epoch) {
            this.epoch = epoch;
            return this;
        }

        public Builder withOpenMode(OpenMode openMode) {
            this.openMode = openMode;
            return this;
        }

        public Builder withBucketId(short bucketId) {
            this.bucketId = bucketId;
            return this;
        }

        /** Sets metric ownership for readers and writers; existing callers remain unclassified. */
        public Builder withSource(S3RequestSource source) {
            this.source = Objects.requireNonNull(source, "source");
            return this;
        }

        public Builder withType(String type) {
            this.type = type;
            return this;
        }

        /** Enables caller-controlled flushing; defaults to automatic size and timer batching. */
        public Builder withManualMode(boolean manualMode) {
            this.manualMode = manualMode;
            return this;
        }

        /**
         * Selects the loop for all reads and reader index state; null retains the shared default.
         * The caller owns the loop and must keep it running until outstanding reads finish.
         * WAL shutdown does not close this borrowed loop.
         */
        public Builder withReadEventLoop(EventLoop readEventLoop) {
            this.readEventLoop = readEventLoop;
            return this;
        }

        public ObjectWALConfig build() {
            return new ObjectWALConfig(this);
        }
    }
}
