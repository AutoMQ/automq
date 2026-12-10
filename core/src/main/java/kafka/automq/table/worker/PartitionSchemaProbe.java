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

package kafka.automq.table.worker;

import kafka.automq.table.events.CommitRequest;
import kafka.automq.table.events.CommitResponse;
import kafka.automq.table.events.Errors;
import kafka.automq.table.events.WorkerOffset;
import kafka.automq.table.utils.PartitionUtil;
import kafka.cluster.Partition;

import org.apache.kafka.common.record.Record;
import org.apache.kafka.common.utils.BufferSupplier;
import org.apache.kafka.storage.internals.log.FetchDataInfo;
import org.apache.kafka.storage.internals.log.LogConfig;

import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.Supplier;

/** Scans a bounded fetch per partition on the worker event loop without opening an Iceberg file writer. */
final class PartitionSchemaProbe {
    private static final Logger LOGGER = LoggerFactory.getLogger(PartitionSchemaProbe.class);
    private static final int READ_SIZE = 1024 * 1024;

    private final Supplier<IcebergWriter> writers;
    private final WorkerConfig config;
    private final Executor eventLoop;
    private final Map<Integer, WorkerOffset> cursors = new HashMap<>();
    private LogConfig cursorConfig;

    PartitionSchemaProbe(Supplier<IcebergWriter> writers, WorkerConfig config, Executor eventLoop) {
        this.writers = writers;
        this.config = config;
        this.eventLoop = eventLoop;
    }

    void reset() {
        cursors.clear();
    }

    CompletableFuture<CommitResponse> run(CommitRequest request, Map<Integer, Partition> partitions) {
        if (cursorConfig != config.logConfig()) {
            cursorConfig = config.logConfig();
            reset();
        }
        IcebergWriter writer = writers.get();
        CompletableFuture<Result> round = CompletableFuture.completedFuture(new Result(false, null, null));
        for (WorkerOffset offset : request.offsets()) {
            round = round.thenComposeAsync(previous -> previous.schema() != null
                ? CompletableFuture.completedFuture(previous)
                : scan(partitions.get(offset.partition()), offset, writer)
                    .thenApply(result -> new Result(previous.advanced() || result.advanced(), result.source(), result.schema())), eventLoop);
        }
        return round.thenApply(result -> result.schema() == null
            ? CommitResponse.schemaProbe(request, result.advanced() ? Errors.MORE_DATA : Errors.NONE, request.offsets(), null)
            : CommitResponse.schemaProbe(request, Errors.NONE, List.of(result.source()), SchemaParser.toJson(result.schema())));
    }

    private CompletableFuture<Result> scan(Partition partition, WorkerOffset offset, IcebergWriter writer) {
        if (!isLeader(partition, offset)) {
            return CompletableFuture.completedFuture(new Result(false, null, null));
        }
        WorkerOffset cursor = cursors.get(offset.partition());
        long startOffset = Math.max(offset.offset(), partition.log().get().logStartOffset());
        if (cursor != null && cursor.epoch() == offset.epoch()) {
            startOffset = Math.max(startOffset, cursor.offset());
        }

        long start = startOffset;
        CompletableFuture<Result> result = new CompletableFuture<>();
        PartitionWriteTask.READ_LIMITER.acquire(READ_SIZE, () -> {
            CompletableFuture<Void> read = PartitionWriteTask.readAsync(partition, start, READ_SIZE)
                .thenAcceptAsync(fetch -> result.complete(convert(partition, offset, writer, start, fetch)), eventLoop);
            read.exceptionally(error -> {
                LOGGER.warn("[TABLE_SCHEMA_PROBE_FAIL],{}", partition.topicPartition(), error);
                result.complete(new Result(false, null, null));
                return null;
            });
            return read;
        }, eventLoop);
        return result;
    }

    private Result convert(Partition partition, WorkerOffset offset, IcebergWriter writer, long start, FetchDataInfo fetch) {
        try (BufferSupplier buffers = BufferSupplier.create(); RecordsIterator records = new RecordsIterator(start, fetch, buffers)) {
            if (!isLeader(partition, offset)) {
                return new Result(false, null, null);
            }
            while (records.hasNext()) {
                Record record = records.next();
                if (record.offset() < start) {
                    continue;
                }
                Schema schema = writer.probeSchema(offset.partition(), record);
                if (schema != null && canPartition(schema)) {
                    WorkerOffset source = new WorkerOffset(offset.partition(), offset.epoch(), record.offset());
                    // Retry the proposal if the coordinator dies or the response is lost.
                    cursors.put(offset.partition(), source);
                    return new Result(false, source, schema);
                }
            }
            long next = Math.max(start, records.nextOffset());
            cursors.put(offset.partition(), new WorkerOffset(offset.partition(), offset.epoch(), next));
            return new Result(next > start, null, null);
        } catch (Exception e) {
            LOGGER.warn("[TABLE_SCHEMA_PROBE_CONVERT_FAIL],{},offset={}", partition.topicPartition(), start, e);
            return new Result(false, null, null);
        } finally {
            PartitionWriteTask.releaseRecords(fetch);
        }
    }

    private boolean canPartition(Schema schema) {
        try {
            PartitionUtil.buildPartitionSpec(config.partitionBy(), schema);
            return true;
        } catch (IllegalArgumentException e) {
            LOGGER.debug("Record schema is incompatible with the configured table partition spec", e);
            return false;
        }
    }

    private static boolean isLeader(Partition partition, WorkerOffset offset) {
        return partition.isLeader() && partition.getLeaderEpoch() == offset.epoch() && partition.log().isDefined();
    }

    private record Result(boolean advanced, WorkerOffset source, Schema schema) {
    }
}
