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

package com.automq.stream.s3;

import com.automq.stream.api.AppendResult;
import com.automq.stream.api.CreateStreamOptions;
import com.automq.stream.api.FetchResult;
import com.automq.stream.api.OpenStreamOptions;
import com.automq.stream.api.RecordBatch;
import com.automq.stream.api.Stream;
import com.automq.stream.api.StreamClient;
import com.automq.stream.s3.compact.StreamObjectArchiveCleanupTask;
import com.automq.stream.s3.compact.StreamObjectArchiveTask;
import com.automq.stream.s3.compact.StreamObjectCompactor;
import com.automq.stream.s3.context.AppendContext;
import com.automq.stream.s3.context.FetchContext;
import com.automq.stream.s3.metadata.StreamMetadata;
import com.automq.stream.s3.metadata.StreamState;
import com.automq.stream.s3.metrics.MetricsLevel;
import com.automq.stream.s3.metrics.TimerUtil;
import com.automq.stream.s3.metrics.operations.S3Operation;
import com.automq.stream.s3.metrics.stats.OperationLatencyMetrics;
import com.automq.stream.s3.metrics.wrapper.DeltaHistogram;
import com.automq.stream.s3.network.NetworkBandwidthLimiter;
import com.automq.stream.s3.objects.ObjectManager;
import com.automq.stream.s3.operator.ObjectStorage;
import com.automq.stream.s3.streams.StreamArchiveState;
import com.automq.stream.s3.streams.StreamManager;
import com.automq.stream.utils.FutureUtil;
import com.automq.stream.utils.Systems;
import com.automq.stream.utils.ThreadUtils;
import com.automq.stream.utils.Threads;
import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

import static com.automq.stream.s3.compact.StreamObjectCompactor.CompactionType.CLEANUP;
import static com.automq.stream.s3.compact.StreamObjectCompactor.CompactionType.CLEANUP_V1;
import static com.automq.stream.s3.compact.StreamObjectCompactor.CompactionType.MAJOR;
import static com.automq.stream.s3.compact.StreamObjectCompactor.CompactionType.MAJOR_V1;
import static com.automq.stream.s3.compact.StreamObjectCompactor.CompactionType.MINOR;
import static com.automq.stream.s3.compact.StreamObjectCompactor.CompactionType.MINOR_V1;
import static com.automq.stream.s3.compact.StreamObjectCompactor.MINOR_COMPACTION_SIZE_THRESHOLD;
import static com.automq.stream.s3.compact.StreamObjectCompactor.MINOR_V1_COMPACTION_SIZE_THRESHOLD;

public class S3StreamClient implements StreamClient {
    private static final Logger LOGGER = LoggerFactory.getLogger(S3StreamClient.class);
    private static final DeltaHistogram CREATE_STREAM_LATENCY =
        OperationLatencyMetrics.operation(MetricsLevel.INFO, S3Operation.CREATE_STREAM);
    private static final DeltaHistogram OPEN_STREAM_LATENCY =
        OperationLatencyMetrics.operation(MetricsLevel.INFO, S3Operation.OPEN_STREAM);
    private static final long COMPACTION_COOLDOWN_AFTER_OPEN_STREAM = Systems.getEnvLong("AUTOMQ_STREAM_COMPACTION_COOLDOWN_AFTER_OPEN_STREAM", TimeUnit.MINUTES.toMillis(1));
    private static final long MINOR_V1_COMPACTION_INTERVAL = Systems.getEnvLong("AUTOMQ_STREAM_COMPACTION_MINOR_V1_INTERVAL", TimeUnit.MINUTES.toMillis(10));
    private static final long MAJOR_V1_COMPACTION_INTERVAL = Systems.getEnvLong("AUTOMQ_STREAM_COMPACTION_MAJOR_V1_INTERVAL", TimeUnit.MINUTES.toMillis(60));
    private static final long STREAM_OBJECT_COMPACTION_INTERVAL = Systems.getEnvLong(
        "AUTOMQ_STREAM_OBJECT_COMPACTION_INTERVAL", TimeUnit.MINUTES.toMillis(1));
    private static final long MINOR_V1_COMPACTION_SIZE = Systems.getEnvLong("AUTOMQ_STREAM_COMPACTION_MINOR_V1_COMPACTION_SIZE_THRESHOLD", MINOR_V1_COMPACTION_SIZE_THRESHOLD);
    /**
     * When the cluster objects count approaches MAJOR_V1_COMPACTION_MAX_OBJECT_THRESHOLD, the MAJOR_V1 compaction will be triggered.
     * Default value is 400000: 10w partitions ~= 30w streams ~= 40w object
     */
    private static final int MAJOR_V1_COMPACTION_MAX_OBJECT_THRESHOLD = Systems.getEnvInt("AUTOMQ_STREAM_COMPACTION_MAJOR_V1_MAX_OBJECT_THRESHOLD", 400000);
    static final double MAJOR_V1_COMPACTION_OBJECT_COUNT_SOFT_THRESHOLD_RATIO = 0.9;
    // Maximum initial scheduling jitter in milliseconds, used to avoid a broker-wide compaction stampede.
    private static final int STREAM_OBJECT_COMPACTION_JITTER_MAX_DELAY = Systems.getEnvInt(
        "AUTOMQ_STREAM_OBJECT_COMPACTION_JITTER_MAX_DELAY", 1000);
    private static final int STREAM_OBJECT_COMPACTION_THREADS = Systems.getEnvInt("AUTOMQ_STREAM_OBJECT_COMPACTION_THREADS", Math.max(1, Systems.CPU_CORES / 4));
    private final ScheduledExecutorService streamObjectCompactionScheduler = Threads.newSingleThreadScheduledExecutor(
        ThreadUtils.createThreadFactory("stream-object-compaction-scheduler", true), LOGGER, true);
    private final ThreadPoolExecutor streamObjectCompactionExecutor;
    final Map<Long, StreamWrapper> openedStreams;
    private final StreamManager streamManager;
    private final Storage storage;
    private final ObjectManager objectManager;
    private final ObjectStorage objectStorage;
    private final Config config;
    private final NetworkBandwidthLimiter networkInboundBucket;
    private final NetworkBandwidthLimiter networkOutboundBucket;
    private ScheduledFuture<?> scheduledCompactionTaskFuture;

    private final ReentrantLock lock = new ReentrantLock();

    final Map<Long, CompletableFuture<Stream>> openingStreams = new ConcurrentHashMap<>();
    final Map<Long, StreamWrapper> closingStreams = new ConcurrentHashMap<>();

    private boolean closed;
    private boolean forceCloseMark;

    @SuppressWarnings("unused")
    public S3StreamClient(StreamManager streamManager, Storage storage, ObjectManager objectManager,
        ObjectStorage objectStorage, Config config) {
        this(streamManager, storage, objectManager, objectStorage, config, null, null);
    }

    public S3StreamClient(StreamManager streamManager, Storage storage, ObjectManager objectManager,
        ObjectStorage objectStorage, Config config,
        NetworkBandwidthLimiter networkInboundBucket, NetworkBandwidthLimiter networkOutboundBucket) {
        this(streamManager, storage, objectManager, objectStorage, config, networkInboundBucket, networkOutboundBucket,
            new ThreadPoolExecutor(STREAM_OBJECT_COMPACTION_THREADS, STREAM_OBJECT_COMPACTION_THREADS, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(),
                ThreadUtils.createThreadFactory("stream-object-compaction-worker-%d", true)));
    }

    S3StreamClient(StreamManager streamManager, Storage storage, ObjectManager objectManager,
        ObjectStorage objectStorage, Config config, NetworkBandwidthLimiter networkInboundBucket,
        NetworkBandwidthLimiter networkOutboundBucket, ThreadPoolExecutor compactionExecutor) {
        this.streamObjectCompactionExecutor = compactionExecutor;
        this.streamManager = streamManager;
        this.storage = storage;
        this.openedStreams = new ConcurrentHashMap<>();
        this.objectManager = objectManager;
        this.objectStorage = objectStorage;
        this.config = config;
        this.networkInboundBucket = networkInboundBucket;
        this.networkOutboundBucket = networkOutboundBucket;
        ConfigValidator.validate(config);
        startStreamObjectsCompactions();
    }

    @Override
    public CompletableFuture<Stream> createAndOpenStream(CreateStreamOptions options) {
        return runInLock(() -> {
            checkState();
            TimerUtil timerUtil = new TimerUtil();
            return FutureUtil.exec(() -> streamManager.createStream(options.tags()).thenCompose(streamId -> {
                CREATE_STREAM_LATENCY.record(timerUtil.elapsedAs(TimeUnit.NANOSECONDS));
                return openStream0(streamId, options.epoch(), options.tags(), OpenStreamOptions.builder().epoch(options.epoch()).tags(options.tags()).build());
            }), LOGGER, "createAndOpenStream");
        });
    }

    @Override
    public CompletableFuture<Stream> openStream(long streamId, OpenStreamOptions openStreamOptions) {
        return runInLock(() -> {
            checkState();
            return FutureUtil.exec(() -> openStream0(streamId, openStreamOptions.epoch(), openStreamOptions.tags(), openStreamOptions), LOGGER, "openStream");
        });
    }

    @Override
    public Optional<Stream> getStream(long streamId) {
        return runInLock(() -> {
            checkState();
            return Optional.ofNullable(openedStreams.get(streamId));
        });
    }

    /**
     * Start stream objects compactions.
     */
    private void startStreamObjectsCompactions() {
        long compactionJitterDelay = STREAM_OBJECT_COMPACTION_JITTER_MAX_DELAY <= 0 ? 0
            : ThreadLocalRandom.current().nextInt(STREAM_OBJECT_COMPACTION_JITTER_MAX_DELAY);

        scheduledCompactionTaskFuture = streamObjectCompactionScheduler.scheduleWithFixedDelay(() -> {
            try {
                CompactionHint hint = new CompactionHint(objectManager.getObjectsCount().get());
                List<StreamWrapper> operationStreams = new ArrayList<>(openedStreams.values());
                operationStreams.forEach(s -> s.compaction.compact(hint));
            } catch (Throwable e) {
                LOGGER.info("run stream object compaction task failed", e);
            }
        }, compactionJitterDelay, STREAM_OBJECT_COMPACTION_INTERVAL, TimeUnit.MILLISECONDS);
    }

    private CompletableFuture<Stream> openStream0(long streamId, long epoch, Map<String, String> tags,
        OpenStreamOptions options) {
        return runInLock(() -> {
            TimerUtil timerUtil = new TimerUtil();
            CompletableFuture<StreamMetadata> openStreamCf;
            boolean snapshotRead = options.readWriteMode() == OpenStreamOptions.ReadWriteMode.SNAPSHOT_READ;
            if (snapshotRead) {
                openStreamCf = CompletableFuture.completedFuture(new StreamMetadata(streamId, epoch, -1, -1, StreamState.OPENED));
            } else {
                openStreamCf = storage.awaitUpload(streamId)
                    .thenCompose(nil -> streamManager.openStream(streamId, epoch, tags));
            }
            CompletableFuture<Stream> cf = openStreamCf.thenApply(metadata -> {
                StreamWrapper stream = new StreamWrapper(newStream(metadata, options));
                if (!snapshotRead) {
                    runInLock(() -> openedStreams.put(streamId, stream));
                }
                OPEN_STREAM_LATENCY.record(timerUtil.elapsedAs(TimeUnit.NANOSECONDS));
                return stream;
            });
            if (!snapshotRead) {
                openingStreams.put(streamId, cf);
            }
            cf.whenComplete((stream, ex) -> runInLock(() -> {
                if (!snapshotRead) {
                    openingStreams.remove(streamId, cf);
                }
            }));
            return cf;
        });
    }

    S3Stream newStream(StreamMetadata metadata, OpenStreamOptions options) {
        return S3Stream.create(
            metadata.streamId(), metadata.epoch(),
            metadata.startOffset(), metadata.endOffset(),
            storage, streamManager, options);
    }

    @Override
    public void shutdown() {
        LOGGER.info("S3StreamClient start shutting down");
        markClosed();
        // cancel the submitted task if not started; do not interrupt the task if it is running.
        if (scheduledCompactionTaskFuture != null) {
            scheduledCompactionTaskFuture.cancel(false);
        }
        streamObjectCompactionScheduler.shutdown();
        try {
            if (!streamObjectCompactionScheduler.awaitTermination(10, TimeUnit.SECONDS)) {
                LOGGER.warn("await streamObjectCompactionExecutor timeout 10s");
                streamObjectCompactionScheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            streamObjectCompactionScheduler.shutdownNow();
            LOGGER.warn("await streamObjectCompactionExecutor close fail", e);
        }

        streamObjectCompactionExecutor.shutdown();
        streamObjectCompactionExecutor.getQueue().clear();
        try {
            if (!streamObjectCompactionExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
                LOGGER.warn("await streamObjectCompactionExecutor timeout 10s");
            }
        } catch (InterruptedException e) {
            LOGGER.warn("await streamObjectCompactionExecutor close interrupted", e);
            Thread.currentThread().interrupt();
        }

        TimerUtil timerUtil = new TimerUtil();
        closeStreams();
        LOGGER.info("S3StreamClient shutdown, cost {}ms", timerUtil.elapsedAs(TimeUnit.MILLISECONDS));
    }

    private void closeStreams() {
        if (forceCloseMark) {
            runInLock(() -> closingStreams.forEach((streamId, stream) -> {
                LOGGER.info("force close closing stream, streamId={}", streamId);
                stream.close(true);
            }));
        }
        for (; ; ) {
            lock.lock();
            try {
                openedStreams.forEach((streamId, stream) -> {
                    LOGGER.info("trigger stream close, streamId={}", streamId);
                    stream.close(forceCloseMark);
                });
                if (openedStreams.isEmpty() && openingStreams.isEmpty() && closingStreams.isEmpty()) {
                    LOGGER.info("all streams are closed");
                    break;
                }
                LOGGER.info("waiting streams close, opened[{}], opening[{}], closing[{}]", openedStreams.keySet(), openingStreams.keySet(), closingStreams.keySet());
            } finally {
                lock.unlock();
            }
            Threads.sleep(1000);
        }
    }

    public void forceClose() {
        markClosed();
        runInLock(() -> forceCloseMark = true);
        closeStreams();
    }

    private void checkState() {
        if (closed) {
            throw new IllegalStateException("S3StreamClient is already closed");
        }
    }

    private void markClosed() {
        runInLock(() -> closed = true);
    }

    private void runInLock(Runnable runnable) {
        lock.lock();
        try {
            runnable.run();
        } finally {
            lock.unlock();
        }
    }

    private <T> T runInLock(Supplier<T> supplier) {
        lock.lock();
        try {
            return supplier.get();
        } finally {
            lock.unlock();
        }
    }

    public class StreamWrapper implements Stream {
        private final S3Stream stream;
        private final long openedTimestamp = System.currentTimeMillis();
        final Compaction compaction = new Compaction();
        private final StreamObjectArchiveCleanupTask.LeftBoundaryCache archiveCleanupCache =
            new StreamObjectArchiveCleanupTask.LeftBoundaryCache();

        public StreamWrapper(S3Stream stream) {
            this.stream = stream;
        }

        @Override
        public long streamId() {
            return stream.streamId();
        }

        @Override
        public long streamEpoch() {
            return stream.streamEpoch();
        }

        @Override
        public long startOffset() {
            return stream.startOffset();
        }

        @Override
        public long confirmOffset() {
            return stream.confirmOffset();
        }

        @Override
        public void confirmOffset(long offset) {
            stream.confirmOffset(offset);
        }

        @Override
        public long nextOffset() {
            return stream.nextOffset();
        }

        @Override
        public CompletableFuture<AppendResult> append(AppendContext context, RecordBatch recordBatch) {
            return stream.append(context, recordBatch);
        }

        @Override
        public CompletableFuture<FetchResult> fetch(FetchContext context, long startOffset, long endOffset,
            int maxBytesHint) {
            return stream.fetch(context, startOffset, endOffset, maxBytesHint);
        }

        @Override
        public CompletableFuture<Void> trim(long newStartOffset) {
            return stream.trim(newStartOffset);
        }

        @Override
        public CompletableFuture<Void> close() {
            return close(false);
        }

        @Override
        public void beforeClose() {
            stream.beforeClose();
        }

        public CompletableFuture<Void> close(boolean force) {
            return runInLock(() -> {
                CompletableFuture<Stream> cf = new CompletableFuture<>();
                long streamId = streamId();
                archiveCleanupCache.invalidate();
                if (openedStreams.remove(streamId, this)) {
                    closingStreams.put(streamId, this);
                    return stream.close(force).whenComplete((v, e) -> {
                        runInLock(() -> {
                            cf.complete(StreamWrapper.this);
                            closingStreams.remove(streamId, this);
                        });
                    });
                } else {
                    return stream.close(force);
                }
            });
        }

        @Override
        public CompletableFuture<Void> destroy() {
            return runInLock(() -> {
                CompletableFuture<Stream> cf = new CompletableFuture<>();
                archiveCleanupCache.invalidate();
                openedStreams.remove(streamId(), this);
                closingStreams.put(streamId(), this);
                return stream.destroy().whenComplete((v, e) -> runInLock(() -> {
                    cf.complete(StreamWrapper.this);
                    closingStreams.remove(streamId(), this);
                }));
            });
        }

        @Override
        public CompletableFuture<AppendResult> lastAppendFuture() {
            return stream.lastAppendFuture();
        }

        public boolean isClosed() {
            return stream.isClosed();
        }

        /**
         * Whether the underlying stream has been fenced and must stop background writes.
         */
        public boolean isFenced() {
            return stream.isFenced();
        }

        // Owns the per-stream compaction state and its queued/running task.
        class Compaction implements Runnable {
            private long lastMinorCompactionTimestamp = System.currentTimeMillis();
            private long lastMajorCompactionTimestamp = System.currentTimeMillis();
            private long lastMinorV1CompactionTimestamp = System.currentTimeMillis();
            private long lastMajorV1CompactionTimestamp = System.currentTimeMillis();
            // Guarded by this. A non-null type covers both queued and running work.
            private StreamObjectCompactor.CompactionType activeCompactionType;
            private CompactionHint activeCompactionHint;
            private boolean pendingMajor;

            void compact(CompactionHint hint) {
                compact(hint, System.currentTimeMillis());
            }

            synchronized void compact(CompactionHint hint, long now) {
                if (activeCompactionType != null || streamObjectCompactionExecutor.isShutdown()
                    || isClosed() || isFenced() || stream.snapshotRead() || now - openedTimestamp < COMPACTION_COOLDOWN_AFTER_OPEN_STREAM) {
                    return;
                }
                StreamObjectCompactor.CompactionType type;
                if (config.version().isStreamObjectCompactV1Supported()) {
                    if (pendingMajor || now - lastMajorV1CompactionTimestamp > MAJOR_V1_COMPACTION_INTERVAL) {
                        type = MAJOR_V1;
                    } else if (now - lastMinorV1CompactionTimestamp > MINOR_V1_COMPACTION_INTERVAL) {
                        type = MINOR_V1;
                    } else {
                        type = CLEANUP_V1;
                    }
                    // Finish the regular task first; run pressure-triggered MAJOR on a later scan.
                    // A MAJOR attempt clears this request, including when MAJOR is already due.
                    if (shouldRunMajorV1CompactionByObjectCount(hint.objectsCount, MAJOR_V1_COMPACTION_MAX_OBJECT_THRESHOLD)) {
                        pendingMajor = true;
                    }
                } else if (now - lastMajorCompactionTimestamp > TimeUnit.MINUTES.toMillis(config.streamObjectCompactionIntervalMinutes())) {
                    type = MAJOR;
                } else if (now - lastMinorCompactionTimestamp > TimeUnit.MINUTES.toMillis(5)) {
                    type = MINOR;
                } else {
                    type = CLEANUP;
                }
                activeCompactionType = type;
                activeCompactionHint = hint;
                try {
                    streamObjectCompactionExecutor.execute(this);
                } catch (RejectedExecutionException e) {
                    activeCompactionType = null;
                    activeCompactionHint = null;
                }
            }

            @Override
            public void run() {
                StreamObjectCompactor.CompactionType type;
                CompactionHint hint;
                synchronized (this) {
                    type = activeCompactionType;
                    hint = activeCompactionHint;
                }
                boolean attempted = false;
                try {
                    if (streamObjectCompactionExecutor.isShutdown() || isClosed() || isFenced()) {
                        return;
                    }
                    attempted = true;
                    compact(type, hint);
                } catch (Throwable e) {
                    LOGGER.error("Stream object compaction failed, streamId={}, type={}", streamId(), type, e);
                } finally {
                    synchronized (this) {
                        if (attempted) {
                            // Failed attempts also advance the interval; skipped tasks do not.
                            long now = System.currentTimeMillis();
                            switch (type) {
                                case MINOR -> lastMinorCompactionTimestamp = now;
                                case MAJOR -> lastMajorCompactionTimestamp = now;
                                case MINOR_V1 -> lastMinorV1CompactionTimestamp = now;
                                case MAJOR_V1 -> {
                                    lastMajorV1CompactionTimestamp = now;
                                    pendingMajor = false;
                                }
                                default -> { }
                            }
                        }
                        activeCompactionType = null;
                        activeCompactionHint = null;
                    }
                }
            }

            void compact(StreamObjectCompactor.CompactionType compactionType, CompactionHint hint) {
                // Select the policy-specific threshold here so StreamObjectCompactor only applies the grouping behavior of
                // each compaction type and does not reconstruct size configuration from unrelated parameters.
                long groupSizeThreshold;
                if (MINOR.equals(compactionType)) {
                    groupSizeThreshold = MINOR_COMPACTION_SIZE_THRESHOLD;
                } else if (MINOR_V1.equals(compactionType)) {
                    groupSizeThreshold = MINOR_V1_COMPACTION_SIZE;
                } else {
                    groupSizeThreshold = MAJOR_V1.equals(compactionType) ? majorV1CompactionSize(config)
                        : config.streamObjectCompactionMaxSizeBytes();
                }
                // Under normal object counts, leave small normal objects to MINOR_V1. Disable the filter under object-count
                // pressure so MAJOR_V1 can reduce metadata even before MINOR_V1 has enlarged every small object.
                long majorV1MinNormalObjectSize = hint != null
                    && hint.objectsCount < MAJOR_V1_COMPACTION_MAX_OBJECT_THRESHOLD ? MINOR_V1_COMPACTION_SIZE : 0;
                StreamObjectCompactor.Builder taskBuilder = StreamObjectCompactor.builder()
                    .objectManager(objectManager)
                    .stream(StreamWrapper.this)
                    .objectStorage(objectStorage)
                    .groupSizeThreshold(groupSizeThreshold)
                    .majorV1MinNormalObjectSize(majorV1MinNormalObjectSize);

                if (config.version().isStreamArchiveSupported()) {
                    // Refresh the protection range every round. The Controller still validates commits because
                    // Archive state may change after this snapshot is read.
                    StreamArchiveState archiveState = streamManager.getStreamArchive(streamId(), streamEpoch()).join();
                    long protectedStart = archiveState.archiveMetadataEndOffset();
                    long protectedEnd = archiveState.archivePreparedEndOffset();
                    taskBuilder.compactionFilter(object -> protectedStart == protectedEnd
                        || object.endOffset() <= protectedStart || object.startOffset() >= protectedEnd);
                }
                taskBuilder.build().compact(compactionType);
                if (config.version().isStreamArchiveSupported() && !isClosed() && !isFenced()) {
                    int objectsCountAfterCompaction = objectManager.getObjectsCount().join();
                    archive(archivePressure(objectsCountAfterCompaction, MAJOR_V1_COMPACTION_MAX_OBJECT_THRESHOLD));
                }
            }
        }

        private void archive(StreamObjectArchiveTask.Pressure pressure) {
            if (isClosed() || isFenced() || stream.snapshotRead()
                || System.currentTimeMillis() - openedTimestamp < COMPACTION_COOLDOWN_AFTER_OPEN_STREAM) {
                return;
            }
            try {
                boolean cleanupHealthy = StreamObjectArchiveCleanupTask.builder()
                    .streamManager(streamManager)
                    .objectStorage(objectStorage)
                    .stream(this)
                    .cache(archiveCleanupCache)
                    .build()
                    .cleanup();
                if (!cleanupHealthy) {
                    return;
                }
                StreamObjectArchiveTask.builder()
                    .objectManager(objectManager)
                    .streamManager(streamManager)
                    .objectStorage(objectStorage)
                    .stream(this)
                    .pressure(pressure)
                    .build()
                    .archive();
            } catch (Throwable e) {
                LOGGER.error("[STREAM_OBJECT_ARCHIVE_FAIL],[UNEXPECTED],streamId={}", streamId(), e);
            }
        }
    }

    static boolean shouldRunMajorV1CompactionByObjectCount(int objectsCount, int maxObjectThreshold) {
        return objectsCount >= (int) Math.ceil(maxObjectThreshold * MAJOR_V1_COMPACTION_OBJECT_COUNT_SOFT_THRESHOLD_RATIO);
    }

    static long majorV1CompactionSize(Config config) {
        return config.version().isStreamArchiveSupported() ? 512L * 1024 * 1024
            : config.streamObjectCompactionMaxSizeBytes();
    }

    @VisibleForTesting
    static StreamObjectArchiveTask.Pressure archivePressure(int objectsCount, int maxObjectThreshold) {
        if (objectsCount >= maxObjectThreshold) {
            return StreamObjectArchiveTask.Pressure.HIGH;
        }
        return shouldRunMajorV1CompactionByObjectCount(objectsCount, maxObjectThreshold)
            ? StreamObjectArchiveTask.Pressure.MEDIUM : StreamObjectArchiveTask.Pressure.LOW;
    }

    static class CompactionHint {
        int objectsCount;

        public CompactionHint(int objectsCount) {
            this.objectsCount = objectsCount;
        }

    }

}
