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

package kafka.automq.table.coordinator;

import kafka.automq.table.Channel;
import kafka.automq.table.events.CommitRequest;
import kafka.automq.table.events.CommitResponse;
import kafka.automq.table.events.Envelope;
import kafka.automq.table.events.Errors;
import kafka.automq.table.events.Event;
import kafka.automq.table.events.EventType;
import kafka.automq.table.events.WorkerOffset;
import kafka.automq.table.metric.TableTopicMetricsManager;
import kafka.automq.table.utils.PartitionUtil;
import kafka.automq.table.utils.TableCreation;
import kafka.automq.table.utils.TableIdentifierUtil;
import kafka.log.streamaspect.MetaKeyValue;
import kafka.log.streamaspect.MetaStream;
import kafka.server.MetadataCache;

import org.apache.kafka.storage.internals.log.LogConfig;

import com.automq.stream.s3.metrics.Metrics;
import com.automq.stream.s3.metrics.TimerUtil;
import com.automq.stream.utils.Systems;
import com.automq.stream.utils.ThreadUtils;
import com.automq.stream.utils.Threads;
import com.automq.stream.utils.Time;
import com.automq.stream.utils.threads.EventLoop;

import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

@SuppressWarnings({"CyclomaticComplexity", "NPathComplexity"})
public class TableCoordinator implements Closeable {
    private static final Logger LOGGER = LoggerFactory.getLogger(TableCoordinator.class);
    private static final ScheduledExecutorService SCHEDULER = Threads.newSingleThreadScheduledExecutor("table-coordinator", true, LOGGER);
    private static final ExecutorService EXPIRE_SNAPSHOT_EXECUTOR = Threads.newFixedThreadPool(Systems.CPU_CORES * 2, "table-coordinator-expire-snapshot", true, LOGGER);
    private static final Executor CATALOG_EXECUTOR = new ThreadPoolExecutor(2, 2, 0, TimeUnit.SECONDS,
        new ArrayBlockingQueue<>(128), ThreadUtils.createThreadFactory("table-coordinator-catalog", true));
    private static final String TABLE_COMMIT_CHECKPOINT_KEY = "TABLE_COMMIT_CHECKPOINT";
    private static final String SNAPSHOT_COMMIT_ID = "automq.commit.id";
    private static final String WATERMARK = "automq.watermark";
    private static final UUID NOOP_UUID = new UUID(0, 0);
    private static final long NOOP_WATERMARK = -1L;

    private final Catalog catalog;
    private final String topic;
    private final String name;
    private final MetaStream metaStream;
    private final Channel channel;
    private Table table;
    private final EventLoop eventLoop;
    private final MetadataCache metadataCache;
    private final TableIdentifier tableIdentifier;
    private final Time time = Time.SYSTEM;
    private final long commitTimeout = TimeUnit.SECONDS.toMillis(30);
    private volatile boolean closed = false;
    private final Supplier<LogConfig> config;
    private final BooleanSupplier coordinatedCreation;
    private final IntSupplier leaderEpoch;
    private final Executor catalogExecutor;
    private final Metrics.LongGaugeBundle.LongGauge delayMetric;
    private final Metrics.DoubleGaugeBundle.DoubleGauge fieldsPerSecondMetric;

    public TableCoordinator(Catalog catalog, String topic, MetaStream metaStream, Channel channel,
                            EventLoop eventLoop, MetadataCache metadataCache, Supplier<LogConfig> config) {
        this(catalog, topic, metaStream, channel, eventLoop, metadataCache, config, () -> false, () -> -1);
    }

    /** Coordinates Table Topic commits and, when finalized, S3 Tables creation while partition 0 is led locally. */
    public TableCoordinator(Catalog catalog, String topic, MetaStream metaStream, Channel channel,
        EventLoop eventLoop, MetadataCache metadataCache, Supplier<LogConfig> config, BooleanSupplier coordinatedCreation,
        IntSupplier leaderEpoch) {
        this(catalog, topic, metaStream, channel, eventLoop, metadataCache, config, coordinatedCreation, leaderEpoch, CATALOG_EXECUTOR);
    }

    TableCoordinator(Catalog catalog, String topic, MetaStream metaStream, Channel channel,
        EventLoop eventLoop, MetadataCache metadataCache, Supplier<LogConfig> config, BooleanSupplier coordinatedCreation,
        IntSupplier leaderEpoch, Executor catalogExecutor) {
        this.catalog = catalog;
        this.coordinatedCreation = coordinatedCreation;
        this.leaderEpoch = leaderEpoch;
        this.catalogExecutor = catalogExecutor;
        this.topic = topic;
        this.name = topic;
        this.metaStream = metaStream;
        this.channel = channel;
        this.eventLoop = eventLoop;
        this.metadataCache = metadataCache;
        this.config = config;
        this.tableIdentifier = TableIdentifierUtil.of(config.get().tableTopicNamespace, topic);
        this.delayMetric = TableTopicMetricsManager.registerDelay(topic);
        this.fieldsPerSecondMetric = TableTopicMetricsManager.registerFieldsPerSecond(topic);
    }

    private CommitStatusMachine commitStatusMachine;

    public void start() {
        delayMetric.clear();
        fieldsPerSecondMetric.record(0.0);

        // await for a while to avoid multi coordinators concurrent commit.
        SCHEDULER.schedule(() -> {
            eventLoop.execute(() -> {
                if (closed) {
                    return;
                }
                try {
                    // recover checkpoint from metaStream
                    Optional<ByteBuffer> buf = metaStream.get(TABLE_COMMIT_CHECKPOINT_KEY);
                    if (buf.isPresent()) {
                        Checkpoint checkpoint = Checkpoint.decode(buf.get());
                        commitStatusMachine = new CommitStatusMachine(checkpoint);
                    } else {
                        commitStatusMachine = new CommitStatusMachine();
                    }
                    this.run();
                } catch (Throwable e) {
                    LOGGER.error("[TABLE_COORDINATOR_START_FAIL],{}", this, e);
                    if (!closed && coordinatedCreation.getAsBoolean()) {
                        SCHEDULER.schedule(this::start, 30, TimeUnit.SECONDS);
                    }
                }
            });
        }, 10, TimeUnit.SECONDS);
    }

    @Override
    public void close() {
        // quick close
        closed = true;
        delayMetric.close();
        fieldsPerSecondMetric.close();
        eventLoop.execute(() -> {
            if (commitStatusMachine != null) {
                commitStatusMachine.close();
            }
            LOGGER.info("[TABLE_COORDINATOR_UNLOAD],{}", topic);
        });
    }

    @Override
    public String toString() {
        return "TableCoordinator{" +
            ", topic='" + topic +
            '}';
    }

    private void run() {
        eventLoop.execute(this::run0);
    }

    private void run0() {
        try {
            if (closed) {
                return;
            }
            switch (commitStatusMachine.status) {
                case INIT:
                case COMMITTED:
                    commitStatusMachine.nextRoundCommit();
                    break;
                case REQUEST_COMMIT:
                    commitStatusMachine.tryMoveToCommittedStatus();
                    break;
                default:
                    LOGGER.error("[TABLE_COORDINATOR_UNKNOWN_STATUS],{}", commitStatusMachine.status);
            }
            SCHEDULER.schedule(this::run, 1, TimeUnit.SECONDS);
        } catch (Exception e) {
            if (closed) {
                LOGGER.warn("Error in table coordinator", e);
            } else {
                LOGGER.error("Error in table coordinator", e);
            }
            if (commitStatusMachine != null) {
                commitStatusMachine.close();
            }
            if (!closed) {
                // reset the coordinator and retry later
                SCHEDULER.schedule(this::start, 30, TimeUnit.SECONDS);
            }
        }
    }

    static class CommitInfo {
        UUID commitId;
        long taskOffset;
        long[] nextOffsets;

        public CommitInfo(UUID commitId, long taskOffset, long[] nextOffsets) {
            this.commitId = commitId;
            this.taskOffset = taskOffset;
            this.nextOffsets = nextOffsets;
        }
    }

    class CommitStatusMachine {
        Status status = Status.INIT;

        CommitInfo last;
        CommitInfo processing;

        long lastCommitTimestamp = 0;

        List<DataFile> dataFiles = new ArrayList<>();
        List<DeleteFile> deleteFiles = new ArrayList<>();
        private BitSet readyPartitions;
        private int unreadyPartitionCount;
        private long requestCommitTimestamp = time.milliseconds();
        private long commitFieldCount;
        private long[] partitionWatermarks = new long[0];
        private boolean fastNextCommit;
        private long polledOffset = 0;
        private SchemaProbeRound probe;
        private CatalogTask catalogTask;
        private long nextTableCheck;

        String lastAppliedPartitionBy;

        Channel.SubChannel subChannel;

        public CommitStatusMachine() {
            last = new CommitInfo(NOOP_UUID, 0, new long[0]);
            this.subChannel = channel.subscribeData(topic, Channel.LATEST_OFFSET);
        }

        public CommitStatusMachine(Checkpoint checkpoint) {
            status = checkpoint.status();
            lastCommitTimestamp = checkpoint.lastCommitTimestamp();
            switch (status) {
                case INIT: {
                    throw new IllegalStateException("Invalid checkpoint status: " + status);
                }
                case REQUEST_COMMIT: {
                    last = new CommitInfo(checkpoint.lastCommitId(), checkpoint.taskOffset(), copy(checkpoint.nextOffsets()));
                    processing = new CommitInfo(checkpoint.commitId(), checkpoint.taskOffset(), copy(checkpoint.nextOffsets()));
                    break;
                }
                case PRE_COMMIT: {
                    last = new CommitInfo(checkpoint.lastCommitId(), checkpoint.taskOffset(), copy(checkpoint.nextOffsets()));
                    processing = new CommitInfo(checkpoint.commitId(), checkpoint.taskOffset(), copy(checkpoint.nextOffsets()));
                    // check if the last commit is the same as the last snapshot commit
                    Optional<UUID> lastSnapshotCommitId = getLastSnapshotCommitId();
                    if (lastSnapshotCommitId.isPresent() && Objects.equals(processing.commitId, lastSnapshotCommitId.get())) {
                        // TODO: for true exactly once, iceberg should support conditional commit
                        LOGGER.info("[ALREADY_COMMITED],{}", processing.commitId);
                        last = new CommitInfo(checkpoint.commitId(), checkpoint.taskOffset(), copy(checkpoint.preCommitOffsets()));
                        processing = null;
                        status = Status.COMMITTED;
                    } else {
                        status = Status.REQUEST_COMMIT;
                    }
                    break;
                }
                case COMMITTED: {
                    last = new CommitInfo(checkpoint.lastCommitId(), checkpoint.taskOffset(), copy(checkpoint.nextOffsets()));
                    processing = null;
                    break;
                }
            }

            if (status == Status.REQUEST_COMMIT) {
                //noinspection DataFlowIssue
                int partitionCount = processing.nextOffsets.length;
                readyPartitions = new BitSet(partitionCount);
                unreadyPartitionCount = partitionCount;
                partitionWatermarks = new long[partitionCount];
                Arrays.fill(partitionWatermarks, NOOP_WATERMARK);
            }
            this.subChannel = channel.subscribeData(topic, Optional.ofNullable(processing).map(p -> p.taskOffset).orElse(last.taskOffset));
            LOGGER.info("[LOAD_CHECKPOINT],{},{}", topic, checkpoint);
        }

        public void nextRoundCommit() throws Exception {
            if (coordinatedCreation.getAsBoolean()) {
                if (leaderEpoch.getAsInt() < 0 || !prepareTable()) {
                    return;
                }
            } else {
                probe = null;
                catalogTask = null;
            }

            drainResponses();
            long nextCheck = config.get().tableTopicCommitInterval - (time.milliseconds() - lastCommitTimestamp);
            if (!fastNextCommit && nextCheck > 0) {
                return;
            }
            last.taskOffset = polledOffset;
            processing = new CommitInfo(UUID.randomUUID(), polledOffset, copy(last.nextOffsets));
            int partitionNum = (Integer) metadataCache.numPartitions(topic).get();
            handlePartitionNumChange(partitionNum);
            List<WorkerOffset> workerOffsets = new ArrayList<>(partitionNum);
            for (int partitionId = 0; partitionId < partitionNum; partitionId++) {
                int leaderEpoch = metadataCache.getPartitionInfo(topic, partitionId).get().leaderEpoch();
                long offset = processing.nextOffsets[partitionId];
                workerOffsets.add(new WorkerOffset(partitionId, leaderEpoch, offset));
            }

            status = Status.REQUEST_COMMIT;
            dataFiles = new ArrayList<>();
            deleteFiles = new ArrayList<>();
            readyPartitions = new BitSet(partitionNum);
            unreadyPartitionCount = partitionNum;
            requestCommitTimestamp = time.milliseconds();
            commitFieldCount = 0;
            fastNextCommit = false;

            Checkpoint checkpoint = new Checkpoint(status, processing.commitId, polledOffset,
                processing.nextOffsets, last.commitId, lastCommitTimestamp, new long[0]);
            metaStream.append(MetaKeyValue.of(TABLE_COMMIT_CHECKPOINT_KEY, ByteBuffer.wrap(checkpoint.encode()))).get();
            int specId = Optional.ofNullable(table).map(t -> t.spec().specId()).orElse(CommitRequest.NOOP_SPEC_ID);
            CommitRequest commitRequest = new CommitRequest(processing.commitId, topic, specId, workerOffsets);
            LOGGER.info("[SEND_COMMIT_REQUEST],{},{}", name, commitRequest);
            channel.send(topic, new Event(time.milliseconds(), EventType.COMMIT_REQUEST, commitRequest));
        }

        private void drainResponses() {
            // drain the sub channel to avoid catchup-read
            for (; ; ) {
                Envelope envelope = subChannel.poll();
                if (envelope == null) {
                    break;
                }
                polledOffset = envelope.offset();
            }
        }

        private boolean prepareTable() throws Exception {
            if (table != null) {
                return true;
            }
            if (catalogTask != null) {
                if (!catalogTask.result().isDone()) {
                    return false;
                }
                CatalogTask completed = catalogTask;
                catalogTask = null;
                if (!ownsCreation(completed.epoch(), completed.config())) {
                    return false;
                }
                table = completed.result().join();
                if (table != null) {
                    fastNextCommit = true;
                    return true;
                }
                if (Arrays.stream(last.nextOffsets).anyMatch(offset -> offset > 0)) {
                    LOGGER.error("[TABLE_MISSING_WITH_CHECKPOINT],{}", tableIdentifier);
                    nextTableCheck = time.milliseconds() + config.get().tableTopicCommitInterval;
                } else {
                    sendSchemaProbe(completed.epoch(), completed.config());
                }
                return false;
            }
            if (probe != null) {
                pollSchemaProbe();
                return false;
            }
            if (time.milliseconds() >= nextTableCheck) {
                int epoch = leaderEpoch.getAsInt();
                LogConfig currentConfig = config.get();
                submitCatalogTask(epoch, currentConfig, () -> {
                    try {
                        return catalog.loadTable(tableIdentifier);
                    } catch (NoSuchTableException missing) {
                        return null;
                    }
                });
            }
            return false;
        }

        private void sendSchemaProbe(int epoch, LogConfig currentConfig) throws Exception {
            int partitionCount = (Integer) metadataCache.numPartitions(topic).get();
            List<WorkerOffset> offsets = new ArrayList<>(partitionCount);
            for (int partition = 0; partition < partitionCount; partition++) {
                int partitionEpoch = metadataCache.getPartitionInfo(topic, partition).get().leaderEpoch();
                long offset = partition < last.nextOffsets.length ? last.nextOffsets[partition] : 0;
                offsets.add(new WorkerOffset(partition, partitionEpoch, offset));
            }
            // Resolve the initial seek-to-end before workers can send their answers.
            drainResponses();
            UUID id = UUID.randomUUID();
            channel.send(topic, new Event(time.milliseconds(), EventType.COMMIT_REQUEST,
                new CommitRequest(id, topic, CommitRequest.NOOP_SPEC_ID, offsets, true)));
            long now = time.milliseconds();
            probe = new SchemaProbeRound(id, epoch, currentConfig, offsets, new BitSet(partitionCount), now);
            nextTableCheck = now + currentConfig.tableTopicCommitInterval;
        }

        private void pollSchemaProbe() {
            if (!ownsCreation(probe.epoch(), probe.config())) {
                probe = null;
                return;
            }
            Envelope envelope;
            while ((envelope = subChannel.poll()) != null) {
                polledOffset = envelope.offset();
                CommitResponse response = envelope.event().payload();
                if (!probe.id().equals(response.commitId()) || !topic.equals(response.topic())) {
                    continue;
                }
                if (handleSchemaProposal(response)) {
                    probe = null;
                    return;
                }
                for (WorkerOffset offset : response.nextOffsets()) {
                    if (matchesProbe(offset)) {
                        probe.completed().set(offset.partition());
                    }
                }
                if (response.code() == Errors.MORE_DATA) {
                    nextTableCheck = 0;
                }
            }
            if (probe.completed().cardinality() == probe.offsets().size()
                || time.milliseconds() - probe.sentAt() >= commitTimeout) {
                probe = null;
            }
        }

        private boolean handleSchemaProposal(CommitResponse response) {
            if (response.proposedSchema() == null || response.code() != Errors.NONE || response.nextOffsets().size() != 1) {
                return false;
            }
            WorkerOffset source = response.nextOffsets().get(0);
            if (!matchesProbe(source)) {
                return false;
            }
            LogConfig currentConfig = probe.config();
            Schema schema;
            PartitionSpec spec;
            try {
                schema = SchemaParser.fromJson(response.proposedSchema());
                spec = PartitionUtil.buildPartitionSpec(PartitionUtil.parsePartitionBy(currentConfig.tableTopicPartitionBy), schema);
            } catch (IllegalArgumentException invalidSchema) {
                LOGGER.warn("[TABLE_SCHEMA_PROPOSAL_INVALID],{},{}", tableIdentifier, source, invalidSchema);
                return false;
            }
            submitCatalogTask(probe.epoch(), currentConfig, () -> {
                if (!hasCurrentEpoch(source)) {
                    return null;
                }
                TableCreation.create(catalog, tableIdentifier, schema, spec, currentConfig.tableTopicLocation,
                    currentConfig.tableTopicIcebergAutoCreateProperties);
                return catalog.loadTable(tableIdentifier);
            });
            return true;
        }

        private boolean matchesProbe(WorkerOffset source) {
            if (source.partition() < 0 || source.partition() >= probe.offsets().size()) {
                return false;
            }
            WorkerOffset requested = probe.offsets().get(source.partition());
            return source.epoch() == requested.epoch() && source.offset() >= requested.offset() && hasCurrentEpoch(source);
        }

        private boolean hasCurrentEpoch(WorkerOffset source) {
            var current = metadataCache.getPartitionInfo(topic, source.partition());
            return current.isDefined() && current.get().leaderEpoch() == source.epoch();
        }

        private void submitCatalogTask(int epoch, LogConfig currentConfig, Supplier<Table> task) {
            CompletableFuture<Table> result = CompletableFuture.supplyAsync(
                () -> ownsCreation(epoch, currentConfig) ? task.get() : null, catalogExecutor);
            catalogTask = new CatalogTask(epoch, currentConfig, result);
        }

        private boolean ownsCreation(int epoch, LogConfig currentConfig) {
            return epoch >= 0 && !closed && coordinatedCreation.getAsBoolean()
                && leaderEpoch.getAsInt() == epoch && config.get() == currentConfig;
        }

        public void tryMoveToCommittedStatus() throws Exception {
            for (; ; ) {
                boolean awaitCommitTimeout = (time.milliseconds() - requestCommitTimestamp) > commitTimeout;
                if (!awaitCommitTimeout) {
                    for (; ; ) {
                        Envelope envelope = subChannel.poll();
                        if (envelope == null) {
                            break;
                        } else {
                            polledOffset = envelope.offset();
                            CommitResponse commitResponse = envelope.event().payload();
                            if (!processing.commitId.equals(commitResponse.commitId()) || commitResponse.proposedSchema() != null) {
                                continue;
                            }
                            LOGGER.info("[RECEIVE_COMMIT_RESPONSE],{}", commitResponse);
                            dataFiles.addAll(commitResponse.dataFiles());
                            deleteFiles.addAll(commitResponse.deleteFiles());
                            boolean moveNextOffset = commitResponse.code() == Errors.NONE || commitResponse.code() == Errors.MORE_DATA;
                            for (WorkerOffset nextOffset : commitResponse.nextOffsets()) {
                                if (moveNextOffset) {
                                    processing.nextOffsets[nextOffset.partition()] = Math.max(nextOffset.offset(), processing.nextOffsets[nextOffset.partition()]);
                                }
                                if (!readyPartitions.get(nextOffset.partition())) {
                                    readyPartitions.set(nextOffset.partition());
                                    unreadyPartitionCount--;
                                }
                            }

                            commitFieldCount += commitResponse.topicMetric().fieldCount();
                            commitResponse.partitionMetrics().forEach(m -> {
                                if (m.watermark() != NOOP_WATERMARK) {
                                    partitionWatermarks[m.partition()] = Math.max(partitionWatermarks[m.partition()], m.watermark());
                                }
                            });

                            if (commitResponse.code() == Errors.MORE_DATA) {
                                fastNextCommit = true;
                            }
                        }
                    }
                    if (unreadyPartitionCount != 0) {
                        break;
                    }
                }
                TimerUtil transactionCommitTimer = new TimerUtil();
                Transaction transaction = null;
                if (!dataFiles.isEmpty() || !deleteFiles.isEmpty()) {
                    transaction = getTable().newTransaction();
                    long watermark = watermark(partitionWatermarks);
                    if (deleteFiles.isEmpty()) {
                        AppendFiles appendFiles = transaction.newAppend();
                        appendFiles.set(SNAPSHOT_COMMIT_ID, processing.commitId.toString());
                        appendFiles.set(WATERMARK, Long.toString(watermark));
                        dataFiles.forEach(appendFiles::appendFile);
                        appendFiles.commit();
                    } else {
                        RowDelta delta = transaction.newRowDelta();
                        delta.set(SNAPSHOT_COMMIT_ID, processing.commitId.toString());
                        delta.set(WATERMARK, Long.toString(watermark));
                        dataFiles.forEach(delta::addRows);
                        deleteFiles.forEach(delta::addDeletes);
                        delta.commit();
                    }
                    try {
                        LogConfig currentLogConfig = config.get();
                        if (currentLogConfig.tableTopicExpireSnapshotEnabled) {
                            transaction.expireSnapshots()
                                .expireOlderThan(System.currentTimeMillis() - TimeUnit.HOURS.toMillis(currentLogConfig.tableTopicExpireSnapshotOlderThanHours))
                                .retainLast(currentLogConfig.tableTopicExpireSnapshotRetainLast)
                                .executeDeleteWith(EXPIRE_SNAPSHOT_EXECUTOR)
                                .commit();
                        }
                    } catch (Exception exception) {
                        // skip expire snapshot failure
                        LOGGER.error("[EXPIRE_SNAPSHOT_FAIL],{}", getTable().name(), exception);
                    }
                }

                recordMetrics();
                if (transaction != null) {
                    Checkpoint checkpoint = new Checkpoint(Status.PRE_COMMIT, processing.commitId, last.taskOffset,
                        last.nextOffsets, last.commitId, lastCommitTimestamp, processing.nextOffsets);
                    metaStream.append(MetaKeyValue.of(TABLE_COMMIT_CHECKPOINT_KEY, ByteBuffer.wrap(checkpoint.encode()))).get();
                    transaction.commitTransaction();
                    if (awaitCommitTimeout) {
                        LOGGER.warn("[COMMIT_AWAIT_TIMEOUT],{}", processing.commitId);
                    }
                }
                lastCommitTimestamp = time.milliseconds();

                status = Status.COMMITTED;
                Checkpoint checkpoint = new Checkpoint(status, NOOP_UUID, polledOffset,
                    processing.nextOffsets, processing.commitId, lastCommitTimestamp, new long[0]);
                metaStream.append(MetaKeyValue.of(TABLE_COMMIT_CHECKPOINT_KEY, ByteBuffer.wrap(checkpoint.encode()))).get();
                LOGGER.info("[COMMIT_COMPLETE],{},{},commitCost={}ms,total={}ms", name, processing.commitId,
                    transactionCommitTimer.elapsedAs(TimeUnit.MILLISECONDS), lastCommitTimestamp - requestCommitTimestamp);
                last = processing;
                processing = null;

                if (awaitCommitTimeout) {
                    fastNextCommit = true;
                }

                if (tryEvolvePartition()) {
                    // Let workers know the partition evolution.
                    fastNextCommit = true;
                    LOGGER.info("[TABLE_PARTITION_EVOLUTION],{}", config.get().tableTopicPartitionBy);
                }

                break;
            }
        }

        public void close() {
            if (subChannel != null) {
                subChannel.close();
            }
        }

        private Table getTable() {
            if (table == null) {
                table = catalog.loadTable(tableIdentifier);
            }
            return table;
        }

        private void handlePartitionNumChange(int partitionNum) {
            if (partitionNum > processing.nextOffsets.length) {
                long[] newNextOffsets = new long[partitionNum];
                System.arraycopy(processing.nextOffsets, 0, newNextOffsets, 0, processing.nextOffsets.length);
                processing.nextOffsets = newNextOffsets;
            }
            if (partitionNum > partitionWatermarks.length) {
                long[] newPartitionWatermarks = new long[partitionNum];
                System.arraycopy(partitionWatermarks, 0, newPartitionWatermarks, 0, partitionWatermarks.length);
                for (int i = partitionWatermarks.length; i < partitionNum; i++) {
                    newPartitionWatermarks[i] = NOOP_WATERMARK;
                }
                partitionWatermarks = newPartitionWatermarks;
            }
        }

        private void recordMetrics() {
            long now = System.currentTimeMillis();
            double fps = commitFieldCount * 1000.0 / Math.max(now - lastCommitTimestamp, 1);
            fieldsPerSecondMetric.record(fps);
            long watermarkTimestamp = watermark(partitionWatermarks);
            if (watermarkTimestamp == NOOP_WATERMARK) {
                delayMetric.clear();
            } else {
                delayMetric.record(Math.max(now - watermarkTimestamp, 0));
            }
        }

        private boolean tryEvolvePartition() {
            String newPartitionBy = config.get().tableTopicPartitionBy;
            if (Objects.equals(newPartitionBy, lastAppliedPartitionBy) || StringUtils.isBlank(newPartitionBy) || table == null) {
                return false;
            }
            boolean changed = PartitionUtil.evolve(PartitionUtil.parsePartitionBy(newPartitionBy), table);
            lastAppliedPartitionBy = newPartitionBy;
            return changed;
        }

        private Optional<UUID> getLastSnapshotCommitId() {
            try {
                if (table == null) {
                    table = catalog.loadTable(tableIdentifier);
                }
                Snapshot snapshot = table.currentSnapshot();
                return Optional.ofNullable(snapshot).map(s -> s.summary().get(SNAPSHOT_COMMIT_ID)).map(UUID::fromString);
            } catch (NoSuchTableException ex) {
                if (coordinatedCreation.getAsBoolean()) {
                    // A prepared commit cannot be resolved until the original table becomes readable.
                    throw ex;
                }
                return Optional.empty();
            }
        }

    }

    private record SchemaProbeRound(UUID id, int epoch, LogConfig config, List<WorkerOffset> offsets, BitSet completed, long sentAt) {
    }

    private record CatalogTask(int epoch, LogConfig config, CompletableFuture<Table> result) {
    }

    static long watermark(long[] watermarks) {
        boolean match = false;
        long watermark = Long.MAX_VALUE;
        for (long w : watermarks) {
            if (w != NOOP_WATERMARK) {
                match = true;
                watermark = Math.min(watermark, w);
            }
        }
        if (!match) {
            return NOOP_WATERMARK;
        }
        return watermark;
    }

    static long[] copy(long[] array) {
        return Arrays.copyOf(array, array.length);
    }
}
