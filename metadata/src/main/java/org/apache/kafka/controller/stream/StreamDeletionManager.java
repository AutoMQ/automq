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

package org.apache.kafka.controller.stream;

import org.apache.kafka.common.errors.NotControllerException;
import org.apache.kafka.common.metadata.RemoveS3StreamObjectRecord;
import org.apache.kafka.common.metadata.RemoveS3StreamRecord;
import org.apache.kafka.common.utils.LogContext;
import org.apache.kafka.controller.ControllerResult;
import org.apache.kafka.controller.QuorumController;
import org.apache.kafka.metadata.stream.S3Object;
import org.apache.kafka.metadata.stream.S3ObjectState;
import org.apache.kafka.metadata.stream.S3StreamObject;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.timeline.SnapshotRegistry;
import org.apache.kafka.timeline.TimelineHashSet;

import com.automq.stream.s3.compact.CompactOperations;
import com.automq.stream.s3.metadata.StreamState;

import org.slf4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;

/** Drains marked streams on the Controller event thread. Only replay updates the pending set. */
final class StreamDeletionManager {
    static final int MAX_OBJECTS_PER_BATCH = 1_000;
    private final TimelineHashSet<Long> pendingStreams;
    private final AtomicBoolean inFlight = new AtomicBoolean(false);
    private final QuorumController quorumController;
    private final Map<Long, StreamRuntimeMetadata> streams;
    private final S3ObjectControlManager objectManager;
    private final int maxRecordsPerBatch;
    private final Logger log;
    private volatile boolean closed = false;

    StreamDeletionManager(QuorumController quorumController, SnapshotRegistry registry,
        Map<Long, StreamRuntimeMetadata> streams, S3ObjectControlManager objectManager,
        int maxRecordsPerBatch, LogContext logContext) {
        this.pendingStreams = new TimelineHashSet<>(registry, 0);
        this.quorumController = quorumController;
        this.streams = streams;
        this.objectManager = objectManager;
        this.maxRecordsPerBatch = maxRecordsPerBatch;
        this.log = logContext.logger(StreamDeletionManager.class);
    }

    void onStreamReplayed(long streamId, boolean deletionMarked) {
        if (deletionMarked) {
            pendingStreams.add(streamId);
        } else {
            pendingStreams.remove(streamId);
        }
    }

    void onStreamRemoved(long streamId) {
        pendingStreams.remove(streamId);
    }

    void close() {
        closed = true;
    }

    void schedule() {
        if (closed || !quorumController.isActive() || !inFlight.compareAndSet(false, true)) {
            return;
        }
        CompletableFuture<Boolean> future;
        try {
            future = quorumController.appendWriteEvent("cleanupDeletingStreams", OptionalLong.empty(), () -> {
                try {
                    return cleanupNextBatch();
                } catch (Throwable ex) {
                    log.error("Unexpected error cleaning up deleting streams", ex);
                    return ControllerResult.of(Collections.emptyList(), false);
                }
            });
        } catch (Throwable ex) {
            inFlight.set(false);
            log.error("Failed to schedule deleting stream cleanup", ex);
            return;
        }
        future.whenComplete((progress, exception) -> {
            inFlight.set(false);
            if (exception != null) {
                Throwable cause = exception instanceof CompletionException ? exception.getCause() : exception;
                if (cause instanceof NotControllerException) {
                    log.debug("Controller lost leadership during stream cleanup", exception);
                } else {
                    log.error("Failed to clean up deleting streams", exception);
                }
            } else if (Boolean.TRUE.equals(progress) && !closed) {
                schedule();
            }
        });
    }

    ControllerResult<Boolean> cleanupNextBatch() {
        int limit = Math.min(MAX_OBJECTS_PER_BATCH, maxRecordsPerBatch / 2);
        if (limit < 1) {
            log.error("Cannot clean up deleting streams with batch limit {}", maxRecordsPerBatch);
            return ControllerResult.of(Collections.emptyList(), false);
        }
        for (long streamId : pendingStreams) {
            StreamRuntimeMetadata stream = streams.get(streamId);
            if (stream == null || !stream.isDeletionMarked()) {
                continue;
            }
            if (stream.currentState() != StreamState.CLOSED) {
                log.warn("Skipping marked stream {} in state {}", streamId, stream.currentState());
                continue;
            }
            if (stream.streamObjects().isEmpty()) {
                return ControllerResult.atomicOf(Collections.singletonList(new ApiMessageAndVersion(
                    new RemoveS3StreamRecord().setStreamId(streamId), (short) 0)), true);
            }
            ControllerResult<Boolean> batch = cleanupObjects(stream, limit);
            if (batch.response()) {
                return batch;
            }
        }
        return ControllerResult.of(Collections.emptyList(), false);
    }

    private ControllerResult<Boolean> cleanupObjects(StreamRuntimeMetadata stream, int limit) {
        List<Long> objectsToDestroy = new ArrayList<>();
        List<ApiMessageAndVersion> removals = new ArrayList<>();
        for (S3StreamObject reference : stream.streamObjects().values()) {
            long id = reference.objectId();
            S3Object object = objectManager.getObject(id);
            if (object == null || object.getS3ObjectState() == S3ObjectState.MARK_DESTROYED) {
                log.warn("Removing stale object reference: streamId={}, objectId={}, state={}",
                    stream.streamId(), id, object == null ? null : object.getS3ObjectState());
            } else {
                objectsToDestroy.add(id);
            }
            removals.add(new ApiMessageAndVersion(
                new RemoveS3StreamObjectRecord().setStreamId(stream.streamId()).setObjectId(id), (short) 0));
            if (removals.size() == limit) {
                break;
            }
        }
        List<ApiMessageAndVersion> records = new ArrayList<>();
        if (!objectsToDestroy.isEmpty()) {
            ControllerResult<Boolean> destroy = objectManager.markDestroyObjects(objectsToDestroy,
                Collections.nCopies(objectsToDestroy.size(), CompactOperations.DEEP_DELETE));
            if (!destroy.response()) {
                log.error("Failed to mark objects of deleting stream {}: {}", stream.streamId(), objectsToDestroy);
                return ControllerResult.of(Collections.emptyList(), false);
            }
            records.addAll(destroy.records());
        }
        records.addAll(removals);
        return ControllerResult.atomicOf(records, true);
    }
}
