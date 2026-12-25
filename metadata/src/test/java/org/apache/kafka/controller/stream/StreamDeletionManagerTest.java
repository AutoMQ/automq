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
import org.apache.kafka.common.message.CommitStreamObjectRequestData;
import org.apache.kafka.common.message.CommitStreamSetObjectRequestData;
import org.apache.kafka.common.message.CommitStreamSetObjectRequestData.ObjectStreamRange;
import org.apache.kafka.common.message.CommitStreamSetObjectRequestData.StreamObject;
import org.apache.kafka.common.message.CreateStreamsRequestData;
import org.apache.kafka.common.message.DeleteStreamsRequestData.DeleteStreamRequest;
import org.apache.kafka.common.message.DeleteStreamsResponseData.DeleteStreamResponse;
import org.apache.kafka.common.message.OpenStreamsRequestData;
import org.apache.kafka.common.message.UpdateStreamArchiveRequestData.StreamArchiveOperation;
import org.apache.kafka.common.metadata.AssignedS3ObjectIdRecord;
import org.apache.kafka.common.metadata.AssignedStreamIdRecord;
import org.apache.kafka.common.metadata.MetadataRecordType;
import org.apache.kafka.common.metadata.NodeWALMetadataRecord;
import org.apache.kafka.common.metadata.NodeWALUncommittedOffsetsRecord;
import org.apache.kafka.common.metadata.RangeRecord;
import org.apache.kafka.common.metadata.RemoveS3StreamObjectRecord;
import org.apache.kafka.common.metadata.RemoveS3StreamRecord;
import org.apache.kafka.common.metadata.S3ObjectRecord;
import org.apache.kafka.common.metadata.S3StreamArchiveRecord;
import org.apache.kafka.common.metadata.S3StreamEndOffsetsRecord;
import org.apache.kafka.common.metadata.S3StreamObjectRecord;
import org.apache.kafka.common.metadata.S3StreamRecord;
import org.apache.kafka.common.metadata.S3StreamSetObjectRecord;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.LogContext;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.controller.ClusterControlManager;
import org.apache.kafka.controller.ControllerResult;
import org.apache.kafka.controller.FeatureControlManager;
import org.apache.kafka.controller.QuorumController;
import org.apache.kafka.controller.ReplicationControlManager;
import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.writer.ImageWriterOptions;
import org.apache.kafka.image.writer.RecordListWriter;
import org.apache.kafka.metadata.stream.S3ObjectState;
import org.apache.kafka.metadata.stream.StreamTags;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.common.automq.AutoMQVersion;
import org.apache.kafka.timeline.SnapshotRegistry;

import com.automq.stream.s3.Config;
import com.automq.stream.s3.compact.CompactOperations;
import com.automq.stream.s3.metadata.StreamState;
import com.automq.stream.s3.objects.ObjectAttributes;
import com.automq.stream.s3.operator.MemoryObjectStorage;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static com.automq.stream.s3.metadata.ObjectUtils.NOOP_OBJECT_ID;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Tag("S3Unit")
@SuppressWarnings("checkstyle:ClassDataAbstractionCoupling")
class StreamDeletionManagerTest {
    private static final long STREAM = 12;
    private static final long LIVE = 13;
    private static final int COMPOSITE = ObjectAttributes.builder().type(ObjectAttributes.Type.Composite).build().attributes();
    private QuorumController controller;
    private MemoryObjectStorage storage;
    private SnapshotRegistry registry;
    private StreamControlManager manager;
    private S3ObjectControlManager objects;

    private void initialize(int limit, AutoMQVersion version) {
        LogContext context = new LogContext();
        registry = new SnapshotRegistry(context);
        controller = mock(QuorumController.class);
        FeatureControlManager features = mock(FeatureControlManager.class);
        when(features.autoMQVersion()).thenReturn(version);
        MockTime time = new MockTime();
        storage = spy(new MemoryObjectStorage());
        objects = spy(new S3ObjectControlManager(controller, registry, context, "cluster", new Config(),
            storage, () -> version, time));
        manager = new StreamControlManager(controller, registry, context, objects, mock(ClusterControlManager.class),
            features, mock(ReplicationControlManager.class), storage, time, limit);
        manager.replay(new NodeWALMetadataRecord().setNodeId(0).setNodeEpoch(0));
    }

    @AfterEach
    void close() {
        manager.close();
    }

    private static S3StreamRecord stream(long id, StreamState state) {
        return new S3StreamRecord().setStreamId(id).setStreamState(state.toByte())
            .setEpoch(7).setStartOffset(10).setRangeIndex(2);
    }

    private static S3StreamRecord tagged(S3StreamRecord record, String key, String value) {
        record.tags().add(new S3StreamRecord.Tag().setKey(key).setValue(value));
        return record;
    }

    private static S3StreamRecord marker(long id, StreamState state) {
        return tagged(stream(id, state), StreamTags.DeleteMark.KEY, StreamTags.DeleteMark.VALUE);
    }

    private static S3StreamObjectRecord reference(long id, long objectId) {
        return new S3StreamObjectRecord().setStreamId(id).setObjectId(objectId).setStartOffset(10).setEndOffset(20);
    }

    private static S3ObjectRecord object(long id, S3ObjectState state) {
        return new S3ObjectRecord().setObjectId(id).setObjectState(state.toByte())
            .setObjectSize(1024).setAttributes(COMPOSITE);
    }

    private void closedStream(int count) {
        manager.replay(tagged(stream(STREAM, StreamState.CLOSED), "owner", "team"));
        for (int i = 1; i <= count; i++) {
            manager.replay(reference(STREAM, i));
            objects.replay(object(i, S3ObjectState.COMMITTED));
        }
    }

    private ControllerResult<DeleteStreamResponse> delete() {
        return manager.deleteStream(new DeleteStreamRequest().setStreamId(STREAM));
    }

    private ControllerResult<Boolean> nextBatch() {
        return manager.streamDeletionManager().cleanupNextBatch();
    }

    /** Exactly M-1 objects fit with the stream tombstone in one atomic append. */
    @Test
    @Tag("S3Unit")
    void fastPathAtLimit() {
        initialize(6, AutoMQVersion.V2);
        closedStream(5);
        var result = delete();
        assertTrue(result.isAtomic());
        assertEquals(Errors.NONE.code(), result.response().errorCode());
        assertEquals(6, result.records().size());
        assertEquals(STREAM, assertInstanceOf(RemoveS3StreamRecord.class, result.records().get(0).message()).streamId());
        Set<Long> destroyed = new HashSet<>();
        result.records().subList(1, 6).forEach(record -> assertTrue(destroyed.add(deepDeletedId(record))));
        assertEquals(manager.streamsMetadata().get(STREAM).streamObjects().keySet(), destroyed);
    }

    private static long deepDeletedId(ApiMessageAndVersion item) {
        S3ObjectRecord record = assertInstanceOf(S3ObjectRecord.class, item.message());
        assertEquals(S3ObjectState.MARK_DESTROYED.toByte(), record.objectState());
        assertTrue(ObjectAttributes.from(record.attributes()).deepDelete());
        assertEquals(ObjectAttributes.Type.Composite, ObjectAttributes.from(record.attributes()).type());
        return record.objectId();
    }

    /** The marker preserves offsets, tags and epoch, and retries after replay have no side effects. */
    @Test
    @Tag("S3Unit")
    void markerAtLimitAndRollback() {
        initialize(6, AutoMQVersion.V1);
        closedStream(6);
        registry.getOrCreateSnapshot(1L);
        var result = delete();
        assertEquals(Errors.NONE.code(), result.response().errorCode());
        assertTrue(result.isAtomic());
        assertEquals(1, result.records().size());
        assertEquals(1, result.records().get(0).version());
        S3StreamRecord marker = assertInstanceOf(S3StreamRecord.class, result.records().get(0).message());
        assertEquals(STREAM, marker.streamId());
        assertEquals(7, marker.epoch());
        assertEquals(2, marker.rangeIndex());
        assertEquals(10, marker.startOffset());
        assertEquals(StreamState.CLOSED.toByte(), marker.streamState());
        verify(objects, never()).markDestroyObjects(anyList(), anyList());
        manager.replay(marker);
        var metadata = manager.streamsMetadata().get(STREAM);
        assertEquals(Map.of("owner", "team", "DELETE_MARK", "1"), metadata.tags());
        assertEquals(20, metadata.endOffset());
        assertTrue(metadata.isDeletionMarked());
        assertFalse(StreamTags.DeleteMark.isMarked(metadata.tags(1L)));
        var retry = delete();
        assertEquals(Errors.NONE.code(), retry.response().errorCode());
        assertTrue(retry.records().isEmpty());
        assertTrue(nextBatch().response());
        registry.revertToSnapshot(1L);
        assertEquals(Map.of("owner", "team"), metadata.tags());
        assertFalse(metadata.isDeletionMarked());
        // Test set membership independently of the cleaner's defensive tag check.
        metadata.setTags(Map.of("DELETE_MARK", "1"));
        assertFalse(nextBatch().response());
    }

    /** An unsupported marker format or sub-pair batch limit rejects deletion before touching any object. */
    @ParameterizedTest
    @EnumSource(value = AutoMQVersion.class, names = {"V0", "V1"})
    @Tag("S3Unit")
    void rejectsUnencodableDeletion(AutoMQVersion version) {
        int limit = version == AutoMQVersion.V0 ? 4 : 1;
        initialize(limit, version);
        closedStream(0);
        var empty = delete();
        assertEquals(Errors.NONE.code(), empty.response().errorCode());
        assertTrue(empty.isAtomic());
        assertEquals(1, empty.records().size());
        clearInvocations(objects);
        closedStream(limit);
        var result = delete();
        assertEquals(Errors.STREAM_INNER_ERROR.code(), result.response().errorCode());
        assertTrue(result.records().isEmpty());
        verify(objects, never()).markDestroyObjects(anyList(), anyList());
    }

    /** Replacement tags may arrive at open or replay. Empty update records retain the last complete tag set. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @Tag("S3Unit")
    void filtersReservedRequestTags(boolean reservedOnly) {
        initialize(6, AutoMQVersion.V1);
        var create = new CreateStreamsRequestData.CreateStreamRequest();
        var open = new OpenStreamsRequestData.OpenStreamRequest().setStreamEpoch(1);
        Map<String, String> userTags = Map.of(StreamTags.Topic.KEY, "topic", StreamTags.Partition.KEY, "3", "custom", "abc");
        for (String value : List.of("1", "0")) {
            create.tags().add(new CreateStreamsRequestData.Tag().setKey("DELETE_MARK").setValue(value));
            open.tags().add(new OpenStreamsRequestData.Tag().setKey("DELETE_MARK").setValue(value));
        }
        if (!reservedOnly) {
            userTags.forEach((k, v) -> {
                create.tags().add(new CreateStreamsRequestData.Tag().setKey(k).setValue(v));
                open.tags().add(new OpenStreamsRequestData.Tag().setKey(k).setValue(v));
            });
        }
        var created = manager.createStream(0, 0, create);
        replay(created.records());
        long id = created.response().streamId();
        var metadata = manager.streamsMetadata().get(id);
        assertEquals(reservedOnly ? Map.of() : userTags, metadata.tags());
        manager.replay(tagged(new S3StreamRecord().setStreamId(id).setRangeIndex(-1), "old", "tag"));
        var opened = manager.openStream(0, 0, open.setStreamId(id));
        assertEquals(Errors.NONE.code(), opened.response().errorCode());
        replay(opened.records());
        assertEquals(reservedOnly ? Map.of("old", "tag") : userTags, metadata.tags());
        assertFalse(StreamTags.DeleteMark.isMarked(null));
        assertFalse(StreamTags.DeleteMark.isMarked(Map.of("DELETE_MARK", "0")));
    }

    /** Restart from snapshots at all three intermediate boundaries, draining the remaining pairs exactly once. */
    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    @Tag("S3Unit")
    void resumeFromSnapshot(int batchesBeforeRestart) {
        initialize(6, AutoMQVersion.V2);
        List<ApiMessageAndVersion> log = new ArrayList<>();
        closedStream(6);
        log.add(new ApiMessageAndVersion(stream(STREAM, StreamState.CLOSED), (short) 1));
        for (int i = 1; i <= 6; i++) {
            log.add(new ApiMessageAndVersion(reference(STREAM, i), (short) 0));
            log.add(new ApiMessageAndVersion(object(i, S3ObjectState.COMMITTED), (short) 1));
        }
        var marker = delete().records();
        log.addAll(marker);
        replay(marker);
        Set<Long> removed = new HashSet<>();
        for (int i = 0; i < batchesBeforeRestart; i++) {
            log.addAll(drainPairs(removed));
        }

        var image = image(log);
        RecordListWriter writer = new RecordListWriter();
        ImageWriterOptions options = new ImageWriterOptions.Builder().build();
        image.streamsMetadata().write(writer, options);
        image.objectsMetadata().write(writer, options);
        var restored = image(writer.records()).streamsMetadata().getStreamMetadata(STREAM);
        assertEquals("1", restored.tags().find("DELETE_MARK").value());
        assertEquals(6 - removed.size(), restored.getStreamObjects().size());

        manager.close();
        initialize(6, AutoMQVersion.V2);
        replay(writer.records());
        assertTrue(manager.streamsMetadata().get(STREAM).isDeletionMarked());
        for (int i = batchesBeforeRestart; i < 2; i++) {
            drainPairs(removed);
        }
        assertEquals(Set.of(1L, 2L, 3L, 4L, 5L, 6L), removed);
        var finish = nextBatch();
        assertTrue(finish.isAtomic());
        assertTrue(finish.response());
        assertEquals(List.of(new ApiMessageAndVersion(new RemoveS3StreamRecord().setStreamId(STREAM), (short) 0)), finish.records());
        replay(finish.records());
        assertNull(manager.streamsMetadata().get(STREAM));
        assertFalse(nextBatch().response());
    }

    private static MetadataImage image(List<ApiMessageAndVersion> records) {
        MetadataDelta delta = new MetadataDelta(MetadataImage.EMPTY);
        records.forEach(item -> delta.replay(item.message()));
        return delta.apply(MetadataImage.EMPTY.provenance());
    }

    private List<ApiMessageAndVersion> drainPairs(Set<Long> removed) {
        var batch = nextBatch();
        assertTrue(batch.response());
        assertTrue(batch.isAtomic());
        assertEquals(6, batch.records().size());
        Set<Long> destroyed = new HashSet<>();
        Set<Long> unlinked = new HashSet<>();
        for (ApiMessageAndVersion record : batch.records()) {
            if (record.message() instanceof RemoveS3StreamObjectRecord remove) {
                assertEquals(STREAM, remove.streamId());
                assertEquals(0, record.version());
                assertTrue(unlinked.add(remove.objectId()));
                assertTrue(removed.add(remove.objectId()));
            } else {
                assertTrue(destroyed.add(deepDeletedId(record)));
            }
        }
        assertEquals(destroyed, unlinked);
        replay(batch.records());
        return batch.records();
    }

    /** A two-record budget commits one destroy/unlink pair per batch and the stream tombstone last. */
    @Test
    @Tag("S3Unit")
    void minimumBatchDrainsOnePairAtATime() {
        initialize(2, AutoMQVersion.V2);
        closedStream(2);
        replay(delete().records());
        Set<Long> removed = new HashSet<>();
        for (int i = 0; i < 2; i++) {
            var batch = nextBatch();
            assertTrue(batch.isAtomic());
            assertTrue(batch.response());
            assertEquals(2, batch.records().size());
            long id = deepDeletedId(batch.records().get(0));
            assertEquals(new RemoveS3StreamObjectRecord().setStreamId(STREAM).setObjectId(id),
                batch.records().get(1).message());
            assertTrue(removed.add(id));
            replay(batch.records());
        }
        assertEquals(Set.of(1L, 2L), removed);
        var finish = nextBatch();
        assertTrue(finish.isAtomic());
        assertEquals(List.of(new ApiMessageAndVersion(new RemoveS3StreamRecord().setStreamId(STREAM), (short) 0)),
            finish.records());
        replay(finish.records());
        assertFalse(nextBatch().response());
    }

    /** Submission failures and failed futures release the slot, while close stops a pending continuation. */
    @Test
    @Tag("S3Unit")
    void retriesAfterScheduleFailuresUntilClosed() {
        initialize(2, AutoMQVersion.V2);
        CompletableFuture<Boolean> pending = new CompletableFuture<>();
        var notController = new NotControllerException("leadership changed");
        when(controller.<Boolean>appendWriteEvent(any(), any(), any()))
            .thenThrow(new IllegalStateException("submit failed"))
            .thenReturn(CompletableFuture.failedFuture(notController))
            .thenReturn(CompletableFuture.failedFuture(new CompletionException(notController)))
            .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("write failed")))
            .thenReturn(pending);
        Thread testThread = Thread.currentThread();
        when(controller.isActive()).thenAnswer(invocation -> Thread.currentThread() == testThread);
        var cleaner = manager.streamDeletionManager();
        for (int i = 0; i < 5; i++) {
            cleaner.schedule();
        }
        cleaner.schedule();
        verify(controller, times(5)).appendWriteEvent(any(), any(), any());
        manager.close();
        pending.complete(true);
        cleaner.schedule();
        verify(controller, times(5)).appendWriteEvent(any(), any(), any());
    }

    /** An exception generating a cleanup batch leaves the marked stream available for a later tick. */
    @Test
    @Tag("S3Unit")
    void containsBatchGenerationFailure() {
        initialize(2, AutoMQVersion.V2);
        closedStream(2);
        replay(delete().records());
        when(objects.getObject(1L)).thenThrow(new IllegalStateException("object lookup failed"));
        when(objects.getObject(2L)).thenThrow(new IllegalStateException("object lookup failed"));
        List<ControllerResult<?>> attempts = new ArrayList<>();
        doAnswer(invocation -> {
            QuorumController.ControllerWriteOperation<?> operation = invocation.getArgument(2);
            var result = operation.generateRecordsAndResult();
            attempts.add(result);
            return CompletableFuture.completedFuture(result.response());
        }).when(controller).appendWriteEvent(any(), any(), any());
        Thread testThread = Thread.currentThread();
        when(controller.isActive()).thenAnswer(invocation -> Thread.currentThread() == testThread);
        manager.streamDeletionManager().schedule();
        manager.streamDeletionManager().schedule();
        assertEquals(List.of(ControllerResult.of(List.of(), false), ControllerResult.of(List.of(), false)), attempts);
        assertEquals(2, manager.streamsMetadata().get(STREAM).streamObjects().size());
    }

    /** A large Controller batch budget still permits at most 1,000 object removals per write event. */
    @Test
    @Tag("S3Unit")
    void capsObjectsWithLargeBatchBudget() {
        initialize(50_000, AutoMQVersion.V2);
        manager.replay(marker(STREAM, StreamState.CLOSED));
        for (int i = 0; i < 1_001; i++) {
            manager.replay(reference(STREAM, i));
            objects.replay(object(i, S3ObjectState.COMMITTED));
        }
        var batch = nextBatch();
        assertTrue(batch.isAtomic());
        assertEquals(2_000, batch.records().size());
        replay(batch.records());
        assertEquals(1, manager.streamsMetadata().get(STREAM).streamObjects().size());
    }

    /** Invalid open streams and a failed mark must leave their references intact while stale references drain. */
    @Test
    @Tag("S3Unit")
    void skipsBlockedStreamsAndUnlinksStaleReferences() {
        initialize(6, AutoMQVersion.V2);
        manager.replay(marker(0, StreamState.OPENED));
        manager.replay(reference(0, 8));
        manager.replay(marker(1, StreamState.CLOSED));
        manager.replay(reference(1, 9));
        objects.replay(object(9, S3ObjectState.COMMITTED));
        doReturn(ControllerResult.of(List.of(), false)).when(objects)
            .markDestroyObjects(List.of(9L), List.of(CompactOperations.DEEP_DELETE));
        manager.replay(marker(STREAM, StreamState.CLOSED));
        manager.replay(reference(STREAM, 10));
        manager.replay(reference(STREAM, 11));
        objects.replay(object(11, S3ObjectState.MARK_DESTROYED));
        var batch = nextBatch();
        assertTrue(batch.isAtomic());
        assertEquals(2, batch.records().size());
        Set<Long> stale = new HashSet<>();
        for (var record : batch.records()) {
            var remove = assertInstanceOf(RemoveS3StreamObjectRecord.class, record.message());
            assertEquals(STREAM, remove.streamId());
            stale.add(remove.objectId());
        }
        assertEquals(Set.of(10L, 11L), stale);
        replay(batch.records());
        replay(nextBatch().records());
        assertNull(manager.streamsMetadata().get(STREAM));
        assertFalse(nextBatch().response());
        assertEquals(Set.of(8L), manager.streamsMetadata().get(0L).streamObjects().keySet());
        assertEquals(Set.of(9L), manager.streamsMetadata().get(1L).streamObjects().keySet());
    }

    /** Reopen, object commit, and archive update entry points must reject marked streams. */
    @Test
    @Tag("S3Unit")
    void fencesWrites() {
        initialize(6, AutoMQVersion.LATEST);
        manager.replay(marker(STREAM, StreamState.CLOSED));
        for (long epoch : List.of(6L, 7L, 8L)) {
            var request = new OpenStreamsRequestData.OpenStreamRequest().setStreamId(STREAM).setStreamEpoch(epoch);
            request.tags().add(new OpenStreamsRequestData.Tag().setKey("user").setValue("value"));
            var open = manager.openStream(0, 0, request);
            assertFenced(open, open.response().errorCode());
        }
        manager.replay(reference(STREAM, 1));
        manager.replay(new S3StreamArchiveRecord().setStreamId(STREAM).setArchiveStartOffset(10)
            .setArchiveMetadataEndOffset(10).setArchiveEndOffset(20).setArchivePreparedEndOffset(20));
        var req = new CommitStreamObjectRequestData().setStreamId(STREAM).setStreamEpoch(7).setObjectId(1)
            .setStartOffset(10).setEndOffset(20);
        for (var commit : List.of(req, req.duplicate().setStreamEpoch(-1), req.duplicate().setSourceObjectIds(List.of(1L)),
            req.duplicate().setObjectId(NOOP_OBJECT_ID))) {
            var result = manager.commitStreamObject(commit);
            assertFenced(result, result.response().errorCode());
        }
        var archive = manager.updateStreamArchive(0, 0, new StreamArchiveOperation().setStreamId(STREAM));
        assertFenced(archive, archive.response().errorCode());
    }

    private static void assertFenced(ControllerResult<?> result, short error) {
        assertEquals(Errors.STREAM_NOT_EXIST.code(), error);
        assertTrue(result.records().isEmpty());
    }

    /** Legacy indexes and explicit end-offset records must both ignore the marked portion of a mixed upload. */
    @ParameterizedTest
    @EnumSource(value = AutoMQVersion.class, names = {"V1", "V2", "V6"})
    @Tag("S3Unit")
    void mixedCommit(AutoMQVersion version) {
        initialize(6, version);
        manager.replay(marker(STREAM, StreamState.CLOSED));
        manager.replay(reference(STREAM, 1));
        objects.replay(object(1, S3ObjectState.COMMITTED));
        manager.replay(new RangeRecord().setStreamId(STREAM).setRangeIndex(2).setNodeId(0).setEndOffset(20));
        manager.replay(stream(LIVE, StreamState.OPENED));
        manager.replay(new RangeRecord().setStreamId(LIVE).setRangeIndex(2).setNodeId(0).setStartOffset(10));
        if (version.isFastPartitionReassignmentSupported()) {
            addHistoricalResponsibility();
        }
        for (long id : List.of(2L, 3L, 4L)) {
            objects.replay(object(id, S3ObjectState.PREPARED));
        }
        var result = manager.commitStreamSetObject(new CommitStreamSetObjectRequestData().setNodeId(0)
            .setNodeEpoch(0).setObjectId(2).setObjectSize(2048)
            .setObjectStreamRanges(List.of(new ObjectStreamRange().setStreamId(STREAM).setStartOffset(20).setEndOffset(30)))
            .setStreamObjects(List.of(standalone(STREAM, 3, 30), standalone(STREAM, 1, 40), standalone(LIVE, 4, 10))));
        assertEquals(Errors.NONE.code(), result.response().errorCode());
        if (version.isFastPartitionReassignmentSupported()) {
            var wal = result.records().stream().map(ApiMessageAndVersion::message)
                .filter(NodeWALUncommittedOffsetsRecord.class::isInstance).map(NodeWALUncommittedOffsetsRecord.class::cast)
                .findFirst().orElseThrow();
            assertEquals(List.of(new NodeWALUncommittedOffsetsRecord.NodeWALUncommittedOffset()
                .setStreamId(STREAM).setStartOffset(20).setEndOffset(20)), wal.entries());
        }
        replay(result.records());
        assertEquals(20, manager.streamsMetadata().get(STREAM).endOffset());
        assertEquals(Set.of(1L), manager.streamsMetadata().get(STREAM).streamObjects().keySet());
        assertEquals(S3ObjectState.COMMITTED, objects.getObject(1L).getS3ObjectState());
        assertEquals(S3ObjectState.MARK_DESTROYED, objects.getObject(3L).getS3ObjectState());
        verify(objects).markDestroyObjects(List.of(3L), List.of(CompactOperations.DEEP_DELETE));
        assertEquals(Set.of(4L), manager.streamsMetadata().get(LIVE).streamObjects().keySet());
        assertEquals(20, manager.streamsMetadata().get(LIVE).endOffset());
    }

    private static StreamObject standalone(long streamId, long objectId, long start) {
        return new StreamObject().setStreamId(streamId).setObjectId(objectId).setObjectSize(1024)
            .setStartOffset(start).setEndOffset(start + 10);
    }

    private void addHistoricalResponsibility() {
        manager.replay(new NodeWALUncommittedOffsetsRecord().setNodeId(0).setEntries(List.of(
            new NodeWALUncommittedOffsetsRecord.NodeWALUncommittedOffset()
                .setStreamId(STREAM).setStartOffset(10).setEndOffset(20))));
    }

    private void replay(List<ApiMessageAndVersion> records) {
        for (var record : records) {
            ApiMessage message = record.message();
            switch (MetadataRecordType.fromId(message.apiKey())) {
                case S3_STREAM_RECORD -> manager.replay((S3StreamRecord) message);
                case S3_STREAM_ARCHIVE_RECORD -> manager.replay((S3StreamArchiveRecord) message);
                case RANGE_RECORD -> manager.replay((RangeRecord) message);
                case ASSIGNED_STREAM_ID_RECORD -> manager.replay((AssignedStreamIdRecord) message);
                case S3_STREAM_OBJECT_RECORD -> manager.replay((S3StreamObjectRecord) message);
                case REMOVE_S3_STREAM_OBJECT_RECORD -> manager.replay((RemoveS3StreamObjectRecord) message);
                case REMOVE_S3_STREAM_RECORD -> manager.replay((RemoveS3StreamRecord) message);
                case S3_STREAM_SET_OBJECT_RECORD -> manager.replay((S3StreamSetObjectRecord) message);
                case S3_STREAM_END_OFFSETS_RECORD -> manager.replay((S3StreamEndOffsetsRecord) message);
                case NODE_WALUNCOMMITTED_OFFSETS_RECORD -> manager.replay((NodeWALUncommittedOffsetsRecord) message);
                case S3_OBJECT_RECORD -> objects.replay((S3ObjectRecord) message);
                case ASSIGNED_S3_OBJECT_ID_RECORD -> objects.replay((AssignedS3ObjectIdRecord) message);
                default -> throw new AssertionError(message);
            }
        }
    }
}
