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

package com.automq.stream.s3.compact;

import com.automq.stream.s3.CompositeObject;
import com.automq.stream.s3.CompositeObjectReader;
import com.automq.stream.s3.DataBlockIndex;
import com.automq.stream.s3.DefaultByteBufSupplier;
import com.automq.stream.s3.ObjectReader;
import com.automq.stream.s3.ObjectWriter;
import com.automq.stream.s3.S3Stream;
import com.automq.stream.s3.TestUtils;
import com.automq.stream.s3.metadata.ObjectUtils;
import com.automq.stream.s3.metadata.S3ObjectMetadata;
import com.automq.stream.s3.metadata.S3ObjectType;
import com.automq.stream.s3.metadata.StreamOffsetRange;
import com.automq.stream.s3.model.StreamRecordBatch;
import com.automq.stream.s3.objects.CompactStreamObjectRequest;
import com.automq.stream.s3.objects.ObjectAttributes;
import com.automq.stream.s3.objects.ObjectManager;
import com.automq.stream.s3.operator.MemoryObjectStorage;
import com.automq.stream.s3.operator.ObjectStorage;
import com.automq.stream.s3.operator.Writer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiPredicate;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static com.automq.stream.s3.compact.CompactOperations.DELETE;
import static com.automq.stream.s3.compact.CompactOperations.KEEP_DATA;
import static com.automq.stream.s3.compact.StreamObjectCompactor.CompactByCompositeObject;
import static com.automq.stream.s3.compact.StreamObjectCompactor.CompactByPhysicalMerge;
import static com.automq.stream.s3.compact.StreamObjectCompactor.CompactionType.CLEANUP;
import static com.automq.stream.s3.compact.StreamObjectCompactor.CompactionType.MAJOR;
import static com.automq.stream.s3.compact.StreamObjectCompactor.CompactionType.MAJOR_V1;
import static com.automq.stream.s3.compact.StreamObjectCompactor.CompactionType.MINOR_V1;
import static com.automq.stream.s3.compact.StreamObjectCompactor.EXPIRED_OBJECTS_CLEAN_UP_STEP;
import static com.automq.stream.s3.compact.StreamObjectCompactor.SKIP_COMPACTION_TYPE_WHEN_ONE_OBJECT_IN_GROUP;
import static com.automq.stream.s3.compact.StreamObjectCompactor.builder;
import static com.automq.stream.s3.compact.StreamObjectCompactor.cleanupV1Groups;
import static com.automq.stream.s3.compact.StreamObjectCompactor.getObjectFilter;
import static com.automq.stream.s3.compact.StreamObjectCompactor.group0;
import static com.automq.stream.s3.objects.ObjectAttributes.Type.Composite;
import static com.automq.stream.s3.objects.ObjectAttributes.Type.Normal;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Timeout(60)
@Tag("S3Unit")
class StreamObjectCompactorTest {
    private static final short DATA_BUCKET_ID = 3;

    private ObjectManager objectManager;
    private MemoryObjectStorage objectStorage;
    private S3Stream stream;
    private final long streamId = 233L;

    @BeforeEach
    void setUp() {
        objectManager = Mockito.mock(ObjectManager.class);
        objectStorage = new MemoryObjectStorage(DATA_BUCKET_ID);
        stream = Mockito.mock(S3Stream.class);
    }

    List<S3ObjectMetadata> prepareData() throws ExecutionException, InterruptedException {
        // prepare object
        List<S3ObjectMetadata> objects = new LinkedList<>();
        {
            // object-1: offset 10~15
            ObjectWriter writer = ObjectWriter.writer(1, objectStorage, Integer.MAX_VALUE, Integer.MAX_VALUE);
            writer.write(233L, List.of(
                newRecord(10L, 1, 1024),
                newRecord(11L, 1, 1024),
                newRecord(12L, 1, 1024)
            ));
            writer.write(233L, List.of(
                newRecord(13L, 1, 1024),
                newRecord(14L, 1, 1024),
                newRecord(15L, 1, 1024)
            ));
            writer.close().get();
            objects.add(new S3ObjectMetadata(1, S3ObjectType.STREAM, List.of(new StreamOffsetRange(streamId, 10, 16)),
                System.currentTimeMillis(), System.currentTimeMillis(), writer.size(), 1));
        }
        {
            // object-2: offset 16~17
            ObjectWriter writer = ObjectWriter.writer(2, objectStorage, Integer.MAX_VALUE, Integer.MAX_VALUE);
            writer.write(233L, List.of(
                newRecord(16L, 1, 1024)
            ));
            writer.write(233L, List.of(
                newRecord(17L, 1, 1024)
            ));
            writer.close().get();
            objects.add(new S3ObjectMetadata(2, S3ObjectType.STREAM, List.of(new StreamOffsetRange(streamId, 16, 18)),
                System.currentTimeMillis(), System.currentTimeMillis(), writer.size(), 2));
        }
        {
            // object-3: offset 30
            ObjectWriter writer = ObjectWriter.writer(3, objectStorage, Integer.MAX_VALUE, Integer.MAX_VALUE);
            writer.write(233L, List.of(
                newRecord(30L, 1, 1024)
            ));
            writer.close().get();
            objects.add(new S3ObjectMetadata(3, S3ObjectType.STREAM, List.of(new StreamOffsetRange(streamId, 30, 31)),
                System.currentTimeMillis(), System.currentTimeMillis(), writer.size(), 3));
        }
        {
            // object-4: offset 31-32
            ObjectWriter writer = ObjectWriter.writer(4, objectStorage, Integer.MAX_VALUE, Integer.MAX_VALUE);
            writer.write(233L, List.of(
                newRecord(31L, 1, 1024)
            ));
            writer.write(233L, List.of(
                newRecord(32L, 1, 1024)
            ));
            writer.close().get();
            objects.add(new S3ObjectMetadata(4, S3ObjectType.STREAM, List.of(new StreamOffsetRange(streamId, 31, 33)),
                System.currentTimeMillis(), System.currentTimeMillis(), writer.size(), 4));
        }
        return objects;
    }

    @Test
    public void testCheckObjectGroupCouldBeCompact() {
        S3ObjectMetadata s3ObjectMetadata = new S3ObjectMetadata(10, S3ObjectType.COMPOSITE,
            List.of(new StreamOffsetRange(1, 0, 512 * 1024 * 1024 * 4L)),
            System.currentTimeMillis());
        s3ObjectMetadata.setObjectSize(512 * 1024 * 1024 * 4L);
        s3ObjectMetadata.setAttributes(ObjectAttributes.builder().type(Composite).build().attributes());

        // check only one objectMetadata in group
        List<S3ObjectMetadata> objectMetadataGroup =
            List.of(s3ObjectMetadata);

        SKIP_COMPACTION_TYPE_WHEN_ONE_OBJECT_IN_GROUP.forEach(type -> {
            boolean doCompact = StreamObjectCompactor.checkObjectGroupCouldBeCompact(objectMetadataGroup,
                0, type);

            // MAJOR_V1 compaction should not compact
            // only one s3ObjectMetadata in group
            // which may cause the object to be linked to itself.
            assertFalse(doCompact);
        });

        boolean doCleanupWhenMajorV1Compaction =
            StreamObjectCompactor.checkObjectGroupCouldBeCompact(objectMetadataGroup,
            512 * 1024 * 1024 * 3, MAJOR_V1);
        // MAJOR_V1 should not trigger cleanup even exceeded threshold for now.
        assertFalse(doCleanupWhenMajorV1Compaction);
    }

    /**
     * group0 must not emit empty groups when a single object's offset delta exceeds Integer.MAX_VALUE.
     */
    @Test
    public void testGroup0_singleObjectExceedsIntMax() {
        long hugeEnd = Integer.MAX_VALUE + 100L;
        S3ObjectMetadata bigObject = new S3ObjectMetadata(
            1, S3ObjectType.STREAM,
            List.of(new StreamOffsetRange(streamId, 0, hugeEnd)),
            System.currentTimeMillis(), System.currentTimeMillis(), 100, 1);
        S3ObjectMetadata normalObject = new S3ObjectMetadata(
            2, S3ObjectType.STREAM,
            List.of(new StreamOffsetRange(streamId, hugeEnd, hugeEnd + 10)),
            System.currentTimeMillis(), System.currentTimeMillis(), 100, 2);

        List<List<S3ObjectMetadata>> groups = group0(
            List.of(bigObject, normalObject), Long.MAX_VALUE, MAJOR, (__, ___) -> true);

        // No group should be empty
        for (List<S3ObjectMetadata> g : groups) {
            assertFalse(g.isEmpty());
        }
        // Both objects must appear in some group
        long totalObjects = groups.stream().mapToLong(List::size).sum();
        assertEquals(2, totalObjects);
    }

    @Test
    public void testGroup0DeduplicatesObjectsByObjectIdAndKeepsLatestMetadata() {
        S3ObjectMetadata first = new S3ObjectMetadata(
            1, S3ObjectType.STREAM,
            List.of(new StreamOffsetRange(streamId, 0, 10)),
            System.currentTimeMillis(), System.currentTimeMillis(), 100, 1);
        S3ObjectMetadata duplicate = new S3ObjectMetadata(
            1, S3ObjectType.STREAM,
            List.of(new StreamOffsetRange(streamId, 10, 20)),
            System.currentTimeMillis(), System.currentTimeMillis(), 100, 2);
        S3ObjectMetadata second = new S3ObjectMetadata(
            2, S3ObjectType.STREAM,
            List.of(new StreamOffsetRange(streamId, 10, 20)),
            System.currentTimeMillis(), System.currentTimeMillis(), 100, 3);

        List<List<S3ObjectMetadata>> groups = group0(List.of(first, duplicate, second), Long.MAX_VALUE, MAJOR,
            (__, ___) -> true);

        List<S3ObjectMetadata> deduplicated = groups.stream().flatMap(List::stream).collect(Collectors.toList());
        assertEquals(List.of(duplicate, second), deduplicated);
    }

    @Test
    public void testCompact() throws ExecutionException, InterruptedException {
        List<S3ObjectMetadata> objects = prepareData();
        when(objectManager.getStreamObjects(eq(streamId), eq(0L), eq(32L), eq(Integer.MAX_VALUE)))
            .thenReturn(CompletableFuture.completedFuture(objects));
        AtomicLong nextObjectId = new AtomicLong(5);
        doAnswer(invocationOnMock -> CompletableFuture.completedFuture(nextObjectId.getAndIncrement())).when(objectManager).prepareObject(anyInt(), anyLong());
        when(objectManager.compactStreamObject(any())).thenReturn(CompletableFuture.completedFuture(null));
        when(stream.streamId()).thenReturn(streamId);
        when(stream.startOffset()).thenReturn(14L);
        when(stream.confirmOffset()).thenReturn(32L);

        StreamObjectCompactor task = builder().objectManager(objectManager).objectStorage(objectStorage)
            .groupSizeThreshold(1024 * 1024 * 1024).stream(stream).dataBlockGroupSizeThreshold(1).build();
        task.compact(MAJOR);

        ArgumentCaptor<CompactStreamObjectRequest> ac = ArgumentCaptor.forClass(CompactStreamObjectRequest.class);
        verify(objectManager, times(2)).compactStreamObject(ac.capture());

        // verify compact request
        List<CompactStreamObjectRequest> requests = ac.getAllValues();
        CompactStreamObjectRequest req1 = requests.get(0);
        assertEquals(DATA_BUCKET_ID, ObjectAttributes.from(req1.getAttributes()).bucket());
        assertEquals(5, req1.getObjectId());
        assertEquals(233L, req1.getStreamId());
        assertEquals(13L, req1.getStartOffset());
        assertEquals(18L, req1.getEndOffset());
        assertEquals(List.of(1L, 2L), req1.getSourceObjectIds());

        CompactStreamObjectRequest req2 = requests.get(1);
        assertEquals(DATA_BUCKET_ID, ObjectAttributes.from(req2.getAttributes()).bucket());
        assertEquals(6, req2.getObjectId());
        assertEquals(233L, req2.getStreamId());
        assertEquals(30L, req2.getStartOffset());
        assertEquals(33L, req2.getEndOffset());
        assertEquals(List.of(3L, 4L), req2.getSourceObjectIds());

        // verify compacted object record
        {
            S3ObjectMetadata metadata = new S3ObjectMetadata(5, req1.getAttributes());
            metadata.setObjectSize(req1.getObjectSize());
            ObjectReader objectReader = ObjectReader.reader(metadata, objectStorage);
            assertEquals(3, objectReader.basicObjectInfo().get().indexBlock().count());
            ObjectReader.FindIndexResult rst = objectReader.find(streamId, 13L, 18L).get();
            assertEquals(3, rst.streamDataBlocks().size());
            ObjectReader.DataBlockGroup dataBlockGroup1 = objectReader.read(rst.streamDataBlocks().get(0).dataBlockIndex()).get();
            try (dataBlockGroup1) {
                assertEquals(3, dataBlockGroup1.recordCount());
                Iterator<StreamRecordBatch> it = dataBlockGroup1.iterator();
                assertEquals(13L, it.next().getBaseOffset());
                assertEquals(14L, it.next().getBaseOffset());
                assertEquals(15L, it.next().getBaseOffset());
                assertFalse(it.hasNext());
            }
            ObjectReader.DataBlockGroup dataBlockGroup2 = objectReader.read(rst.streamDataBlocks().get(1).dataBlockIndex()).get();
            try (dataBlockGroup2) {
                assertEquals(1, dataBlockGroup2.recordCount());
                Iterator<StreamRecordBatch> it = dataBlockGroup2.iterator();
                assertEquals(16L, it.next().getBaseOffset());
            }
            ObjectReader.DataBlockGroup dataBlockGroup3 = objectReader.read(rst.streamDataBlocks().get(2).dataBlockIndex()).get();
            try (dataBlockGroup3) {
                assertEquals(1, dataBlockGroup3.recordCount());
                Iterator<StreamRecordBatch> it = dataBlockGroup3.iterator();
                assertEquals(17L, it.next().getBaseOffset());
            }
            objectReader.close();
        }
        {
            S3ObjectMetadata metadata = new S3ObjectMetadata(6, req2.getAttributes());
            metadata.setObjectSize(req2.getObjectSize());
            ObjectReader objectReader = ObjectReader.reader(metadata, objectStorage);
            assertEquals(3, objectReader.basicObjectInfo().get().indexBlock().count());
            ObjectReader.FindIndexResult rst = objectReader.find(streamId, 30L, 33L).get();
            assertEquals(3, rst.streamDataBlocks().size());
            ObjectReader.DataBlockGroup dataBlockGroup1 = objectReader.read(rst.streamDataBlocks().get(0).dataBlockIndex()).get();
            try (dataBlockGroup1) {
                assertEquals(1, dataBlockGroup1.recordCount());
                Iterator<StreamRecordBatch> it = dataBlockGroup1.iterator();
                assertEquals(30L, it.next().getBaseOffset());
                assertFalse(it.hasNext());
            }
            ObjectReader.DataBlockGroup dataBlockGroup2 = objectReader.read(rst.streamDataBlocks().get(1).dataBlockIndex()).get();
            try (dataBlockGroup2) {
                assertEquals(1, dataBlockGroup2.recordCount());
                Iterator<StreamRecordBatch> it = dataBlockGroup2.iterator();
                assertEquals(31L, it.next().getBaseOffset());
            }
            ObjectReader.DataBlockGroup dataBlockGroup3 = objectReader.read(rst.streamDataBlocks().get(2).dataBlockIndex()).get();
            try (dataBlockGroup3) {
                assertEquals(1, dataBlockGroup3.recordCount());
                Iterator<StreamRecordBatch> it = dataBlockGroup3.iterator();
                assertEquals(32L, it.next().getBaseOffset());
            }
            objectReader.close();
        }
    }

    private StreamObjectCompactor prepareCompactor() throws Exception {
        List<S3ObjectMetadata> objects = prepareData();
        objectStorage = spy(objectStorage);
        when(stream.streamId()).thenReturn(streamId);
        when(stream.streamEpoch()).thenReturn(4L);
        when(stream.confirmOffset()).thenReturn(33L);
        when(objectManager.getStreamObjects(streamId, 0, 33, Integer.MAX_VALUE))
            .thenReturn(CompletableFuture.completedFuture(objects));
        when(objectManager.prepareObject(eq(1), anyLong())).thenReturn(CompletableFuture.completedFuture(5L))
            .thenReturn(CompletableFuture.completedFuture(6L));
        when(objectManager.compactStreamObject(any())).thenReturn(CompletableFuture.completedFuture(null));
        return builder().objectManager(objectManager).objectStorage(objectStorage).stream(stream)
            .groupSizeThreshold(1024 * 1024).build();
    }

    private Writer spyOnOutputWriter() {
        String output = ObjectUtils.genKey(0, 5);
        Writer writer = spy(objectStorage.writer(new ObjectStorage.WriteOptions(), output));
        doReturn(writer).when(objectStorage).writer(any(), eq(output));
        return writer;
    }

    private void verifyOnlyPreparedOutputDiscarded() {
        ArgumentCaptor<CompactStreamObjectRequest> captor = ArgumentCaptor.forClass(CompactStreamObjectRequest.class);
        verify(objectManager).compactStreamObject(captor.capture());
        CompactStreamObjectRequest cleanup = captor.getValue();
        assertEquals(ObjectUtils.NOOP_OBJECT_ID, cleanup.getObjectId());
        assertEquals(streamId, cleanup.getStreamId());
        assertEquals(4L, cleanup.getStreamEpoch());
        assertEquals(ObjectUtils.NOOP_OFFSET, cleanup.getStartOffset());
        assertEquals(ObjectUtils.NOOP_OFFSET, cleanup.getEndOffset());
        assertEquals(List.of(5L), cleanup.getSourceObjectIds());
        assertEquals(List.of(DELETE), cleanup.getOperations());
        assertTrue(objectStorage.getDeleteObjectKeys().isEmpty());
    }

    /**
     * Closing during the first commit must preserve its output and prevent allocation for the next group.
     */
    @Test
    void testCloseBetweenGroups() throws Exception {
        StreamObjectCompactor compactor = prepareCompactor();
        when(objectManager.compactStreamObject(any())).thenAnswer(invocation -> {
            when(stream.isClosed()).thenReturn(true);
            return CompletableFuture.completedFuture(null);
        });

        compactor.compact0(MAJOR);

        verify(objectManager).prepareObject(eq(1), anyLong());
        verify(objectManager).compactStreamObject(any());
        assertTrue(objectStorage.contains(ObjectUtils.genKey(0, 5)));
        assertTrue(objectStorage.getDeleteObjectKeys().isEmpty());
    }

    /**
     * A close while allocating an object ID must stop both merge strategies before opening a writer.
     */
    @ParameterizedTest
    @EnumSource(value = StreamObjectCompactor.CompactionType.class, names = {"MAJOR", "MAJOR_V1"})
    void testCloseDuringPrepare(StreamObjectCompactor.CompactionType type) throws Exception {
        StreamObjectCompactor compactor = prepareCompactor();
        when(objectManager.prepareObject(eq(1), anyLong())).thenAnswer(invocation -> {
            when(stream.isClosed()).thenReturn(true);
            return CompletableFuture.completedFuture(5L);
        });

        compactor.compact0(type);

        verify(objectManager).prepareObject(eq(1), anyLong());
        verifyOnlyPreparedOutputDiscarded();
        verify(objectStorage, never()).writer(any(), any());
        assertFalse(objectStorage.contains(ObjectUtils.genKey(0, 5)));
    }

    /**
     * If the stream closes as the upload completes, discard only the output, including for a composite manifest.
     */
    @ParameterizedTest
    @EnumSource(value = StreamObjectCompactor.CompactionType.class, names = {"MAJOR", "MAJOR_V1"})
    void testCloseAfterUpload(StreamObjectCompactor.CompactionType type) throws Exception {
        StreamObjectCompactor compactor = prepareCompactor();
        Writer writer = spyOnOutputWriter();
        doAnswer(invocation -> {
            when(stream.isClosed()).thenReturn(true);
            return invocation.callRealMethod();
        }).when(writer).close();

        compactor.compact0(type);

        verify(writer).close();
        verifyOnlyPreparedOutputDiscarded();
        verify(objectManager).prepareObject(eq(1), anyLong());
        assertTrue(objectStorage.contains(ObjectUtils.genKey(0, 1)));
        assertTrue(objectStorage.contains(ObjectUtils.genKey(0, 2)));
    }

    /**
     * If the stream closes while reading the first index, do not start another read or copy that object.
     */
    @ParameterizedTest
    @EnumSource(value = StreamObjectCompactor.CompactionType.class, names = {"MAJOR", "MAJOR_V1"})
    void testCloseDuringIndexRead(StreamObjectCompactor.CompactionType type) throws Exception {
        StreamObjectCompactor compactor = prepareCompactor();
        Writer writer = spyOnOutputWriter();
        doAnswer(invocation -> {
            when(stream.isClosed()).thenReturn(true);
            return invocation.callRealMethod();
        }).when(objectStorage).rangeRead(any(), eq(ObjectUtils.genKey(0, 1)), anyLong(), anyLong());

        compactor.compact0(type);

        verify(objectStorage, never()).rangeRead(any(), eq(ObjectUtils.genKey(0, 2)), anyLong(), anyLong());
        verify(writer, never()).copyWrite(any(), anyLong(), anyLong());
        verify(writer, never()).close();
        verify(writer).release();
        verifyOnlyPreparedOutputDiscarded();
    }

    /**
     * Closing after the first copy must release the incomplete writer without copying the second source.
     */
    @Test
    void testCloseDuringPhysicalMerge() throws Exception {
        StreamObjectCompactor compactor = prepareCompactor();
        Writer writer = spyOnOutputWriter();
        doAnswer(invocation -> {
            when(stream.isClosed()).thenReturn(true);
            return invocation.callRealMethod();
        }).when(writer).copyWrite(any(), anyLong(), anyLong());

        compactor.compact0(MAJOR);

        verify(writer).copyWrite(any(), anyLong(), anyLong());
        verify(writer).release();
        verify(writer, never()).close();
        verifyOnlyPreparedOutputDiscarded();
    }

    /**
     * A copy failure during close must release its writer and reservation, even when the cleanup RPC fails.
     */
    @Test
    void testFailedCopyDuringClose() throws Exception {
        StreamObjectCompactor compactor = prepareCompactor();
        Writer writer = spyOnOutputWriter();
        IllegalStateException failure = new IllegalStateException("copy failed");
        doAnswer(invocation -> {
            when(stream.isClosed()).thenReturn(true);
            throw failure;
        }).when(writer).copyWrite(any(), anyLong(), anyLong());
        when(objectManager.compactStreamObject(any())).thenReturn(CompletableFuture.failedFuture(new TimeoutException()));

        assertSame(failure, assertThrows(IllegalStateException.class, () -> compactor.compact0(MAJOR)));
        verify(writer).release();
        verifyOnlyPreparedOutputDiscarded();
    }

    /**
     * A missing reply does not prove the commit failed, even when the stream has since closed.
     */
    @Test
    void testAmbiguousCommitPreservesOutput() throws Exception {
        StreamObjectCompactor compactor = prepareCompactor();
        TimeoutException timeout = new TimeoutException();
        when(objectManager.compactStreamObject(any())).thenAnswer(invocation -> {
            when(stream.isClosed()).thenReturn(true);
            return CompletableFuture.failedFuture(timeout);
        });

        ExecutionException error = assertThrows(ExecutionException.class, () -> compactor.compact0(MAJOR));

        assertSame(timeout, error.getCause());
        verify(objectManager).prepareObject(eq(1), anyLong());
        assertTrue(objectStorage.contains(ObjectUtils.genKey(0, 5)));
        assertTrue(objectStorage.getDeleteObjectKeys().isEmpty());
    }

    /**
     * The expired-object cleanup loop must honor a close between batches without preparing a new object.
     */
    @Test
    void testCloseBetweenCleanupBatches() throws Exception {
        List<S3ObjectMetadata> objects = LongStream.rangeClosed(0, EXPIRED_OBJECTS_CLEAN_UP_STEP)
            .mapToObj(i -> s3ObjectMetadata(i, i, i + 1, 1, Normal)).collect(Collectors.toList());
        when(stream.startOffset()).thenReturn((long) objects.size());
        when(objectManager.getStreamObjects(anyLong(), anyLong(), anyLong(), anyInt()))
            .thenReturn(CompletableFuture.completedFuture(objects));
        when(objectManager.compactStreamObject(any())).thenAnswer(invocation -> {
            when(stream.isClosed()).thenReturn(true);
            return CompletableFuture.completedFuture(null);
        });

        builder().objectManager(objectManager).objectStorage(objectStorage).stream(stream).build().compact0(CLEANUP);

        verify(objectManager).compactStreamObject(any());
        verify(objectManager, never()).prepareObject(anyInt(), anyLong());
    }

    @Test
    public void testCleanup() throws ExecutionException, InterruptedException {
        List<S3ObjectMetadata> objects = prepareData();
        when(objectManager.getStreamObjects(eq(streamId), eq(0L), eq(32L), eq(Integer.MAX_VALUE)))
            .thenReturn(CompletableFuture.completedFuture(objects));
        AtomicLong nextObjectId = new AtomicLong(5);
        doAnswer(invocationOnMock -> CompletableFuture.completedFuture(nextObjectId.getAndIncrement())).when(objectManager).prepareObject(anyInt(), anyLong());
        when(objectManager.compactStreamObject(any())).thenReturn(CompletableFuture.completedFuture(null));
        when(stream.streamId()).thenReturn(streamId);
        when(stream.startOffset()).thenReturn(17L);
        when(stream.confirmOffset()).thenReturn(32L);

        StreamObjectCompactor task = builder().objectManager(objectManager).objectStorage(objectStorage)
            .groupSizeThreshold(1024 * 1024 * 1024).stream(stream).dataBlockGroupSizeThreshold(1).build();
        task.compact(MAJOR);

        ArgumentCaptor<CompactStreamObjectRequest> ac = ArgumentCaptor.forClass(CompactStreamObjectRequest.class);
        verify(objectManager, times(2)).compactStreamObject(ac.capture());
        CompactStreamObjectRequest clean = ac.getAllValues().get(0);
        assertEquals(ObjectUtils.NOOP_OBJECT_ID, clean.getObjectId());
        assertEquals(List.of(1L), clean.getSourceObjectIds());

        CompactStreamObjectRequest compact0 = ac.getAllValues().get(1);
        assertEquals(5, compact0.getObjectId());
    }

    @Test
    public void testCompact_groupBlocks() throws ExecutionException, InterruptedException {
        List<S3ObjectMetadata> objects = prepareData();

        CompactStreamObjectRequest req = new CompactByPhysicalMerge(streamId, 0L, 14L,
            objects.subList(0, 2), 5, 5000, objectStorage).compact(() -> false).get();
        // verify compact request
        assertEquals(DATA_BUCKET_ID, ObjectAttributes.from(req.getAttributes()).bucket());
        assertEquals(5, req.getObjectId());
        assertEquals(233L, req.getStreamId());
        assertEquals(13L, req.getStartOffset());
        assertEquals(18L, req.getEndOffset());
        assertEquals(List.of(1L, 2L), req.getSourceObjectIds());

        // verify compacted object record, expect [13,16) + [16, 17) compact to one data block group.
        {
            S3ObjectMetadata metadata = new S3ObjectMetadata(5, req.getAttributes());
            metadata.setObjectSize(req.getObjectSize());
            ObjectReader objectReader = ObjectReader.reader(metadata, objectStorage);
            assertEquals(2, objectReader.basicObjectInfo().get().indexBlock().count());
            ObjectReader.FindIndexResult rst = objectReader.find(streamId, 13L, 18L).get();
            assertEquals(2, rst.streamDataBlocks().size());
            ObjectReader.DataBlockGroup dataBlockGroup1 = objectReader.read(rst.streamDataBlocks().get(0).dataBlockIndex()).get();
            try (dataBlockGroup1) {
                assertEquals(4, dataBlockGroup1.recordCount());
                Iterator<StreamRecordBatch> it = dataBlockGroup1.iterator();
                assertEquals(13L, it.next().getBaseOffset());
                assertEquals(14L, it.next().getBaseOffset());
                assertEquals(15L, it.next().getBaseOffset());
                assertEquals(16L, it.next().getBaseOffset());
                assertFalse(it.hasNext());
            }
            ObjectReader.DataBlockGroup dataBlockGroup2 = objectReader.read(rst.streamDataBlocks().get(1).dataBlockIndex()).get();
            try (dataBlockGroup2) {
                assertEquals(1, dataBlockGroup2.recordCount());
                Iterator<StreamRecordBatch> it = dataBlockGroup2.iterator();
                StreamRecordBatch record = it.next();
                assertEquals(17L, record.getBaseOffset());
                assertEquals(18L, record.getLastOffset());
            }
            objectReader.close();
        }
    }

    @Test
    public void testGroup() {
        List<S3ObjectMetadata> objects = List.of(
            new S3ObjectMetadata(2, S3ObjectType.STREAM, List.of(new StreamOffsetRange(streamId, 16, 18)),
                System.currentTimeMillis(), System.currentTimeMillis(), 1024, 2),

            new S3ObjectMetadata(3, S3ObjectType.STREAM, List.of(new StreamOffsetRange(streamId, 18, 19)),
                System.currentTimeMillis(), System.currentTimeMillis(), 1, 3),
            new S3ObjectMetadata(4, S3ObjectType.STREAM, List.of(new StreamOffsetRange(streamId, 19, 20)),
                System.currentTimeMillis(), System.currentTimeMillis(), 1, 4),

            new S3ObjectMetadata(5, S3ObjectType.STREAM, List.of(new StreamOffsetRange(streamId, 30, 31)),
                System.currentTimeMillis(), System.currentTimeMillis(), 1, 5),
            new S3ObjectMetadata(6, S3ObjectType.STREAM, List.of(new StreamOffsetRange(streamId, 31, 32)),
                System.currentTimeMillis(), System.currentTimeMillis(), 1, 6)
        );

        BiPredicate<List<S3ObjectMetadata>, Integer> objectFilter = (__, ___) -> true;
        List<List<S3ObjectMetadata>> groups = group0(objects, 512, MAJOR, objectFilter);
        assertEquals(3, groups.size());
        assertEquals(List.of(2L), groups.get(0).stream().map(S3ObjectMetadata::objectId).collect(Collectors.toList()));
        assertEquals(List.of(3L, 4L), groups.get(1).stream().map(S3ObjectMetadata::objectId).collect(Collectors.toList()));
        assertEquals(List.of(5L, 6L), groups.get(2).stream().map(S3ObjectMetadata::objectId).collect(Collectors.toList()));
    }

    /**
     * Given a MINOR_V1 group below the threshold, when the next object crosses the threshold, then the object remains
     * in the current group and the following object starts a new group.
     */
    @Test
    public void testGroupMinorV1CrossesSizeThresholdOnce() {
        List<S3ObjectMetadata> objects = List.of(
            s3ObjectMetadata(1, 0, 1, 3, Normal),
            s3ObjectMetadata(2, 1, 2, 2, Normal),
            s3ObjectMetadata(3, 2, 3, 2, Normal));

        List<List<S3ObjectMetadata>> groups = group0(objects, 4, MINOR_V1, (__, ___) -> true);

        assertEquals(List.of(1L, 2L), groups.get(0).stream().map(S3ObjectMetadata::objectId).toList());
        assertEquals(List.of(3L), groups.get(1).stream().map(S3ObjectMetadata::objectId).toList());
    }

    /**
     * Given a MINOR_V1 group already above the threshold, when another object follows, then the next object starts a
     * new group.
     */
    @Test
    public void testGroupMinorV1DoesNotExtendOversizedGroup() {
        List<S3ObjectMetadata> objects = List.of(
            s3ObjectMetadata(1, 0, 1, 5, Normal),
            s3ObjectMetadata(2, 1, 2, 2, Normal));

        List<List<S3ObjectMetadata>> groups = group0(objects, 4, MINOR_V1, (__, ___) -> true);

        assertEquals(List.of(1L), groups.get(0).stream().map(S3ObjectMetadata::objectId).toList());
        assertEquals(List.of(2L), groups.get(1).stream().map(S3ObjectMetadata::objectId).toList());
    }

    /**
     * Given a hard-threshold compaction group, when the next object would cross the threshold, then it starts a new
     * group.
     */
    @Test
    public void testGroupMajorRetainsHardSizeThreshold() {
        List<S3ObjectMetadata> objects = List.of(
            s3ObjectMetadata(1, 0, 1, 3, Normal),
            s3ObjectMetadata(2, 1, 2, 2, Normal));

        List<List<S3ObjectMetadata>> groups = group0(objects, 4, MAJOR, (__, ___) -> true);

        assertEquals(List.of(1L), groups.get(0).stream().map(S3ObjectMetadata::objectId).toList());
        assertEquals(List.of(2L), groups.get(1).stream().map(S3ObjectMetadata::objectId).toList());
    }

    /**
     * Given legacy Composite objects larger than the finalized MAJOR_V1 target, when grouping runs, then each legacy
     * object remains a valid singleton and is not selected for a rewrite merely to satisfy the smaller target.
     */
    @Test
    public void testMajorV1DoesNotRewriteLegacyOversizedComposites() {
        long legacySize = 10L * 1024 * 1024 * 1024;
        List<S3ObjectMetadata> objects = List.of(
            s3ObjectMetadata(1, 0, 1, legacySize, Composite),
            s3ObjectMetadata(2, 1, 2, legacySize, Composite));

        List<List<S3ObjectMetadata>> groups = group0(objects, 512L * 1024 * 1024, MAJOR_V1,
            getObjectFilter(MAJOR_V1, 0));

        assertEquals(List.of(List.of(objects.get(0)), List.of(objects.get(1))), groups);
        assertFalse(StreamObjectCompactor.checkObjectGroupCouldBeCompact(groups.get(0), 0L, MAJOR_V1));
        assertFalse(StreamObjectCompactor.checkObjectGroupCouldBeCompact(groups.get(1), 0L, MAJOR_V1));
    }

    /**
     * Given a small normal object continuously bridging two composite objects, when MAJOR_V1 filters candidates, then
     * the bridge remains eligible so filtering does not create an artificial offset gap between the composites.
     */
    @Test
    public void testMajorV1IncludesSmallNormalObjectBridgingCompositeObjects() {
        List<S3ObjectMetadata> objects = List.of(
            s3ObjectMetadata(1, 0, 1, 10, Composite),
            s3ObjectMetadata(2, 1, 2, 3, Normal),
            s3ObjectMetadata(3, 2, 3, 10, Composite));

        List<List<S3ObjectMetadata>> groups = group0(objects, 100, MAJOR_V1, getObjectFilter(MAJOR_V1, 4));

        assertEquals(1, groups.size());
        assertEquals(List.of(1L, 2L, 3L),
            groups.get(0).stream().map(S3ObjectMetadata::objectId).toList());
    }

    /**
     * Given a small normal object with a real offset gap on either side, when MAJOR_V1 filters candidates, then the
     * normal object remains excluded because it does not bridge continuous composite objects.
     */
    @Test
    public void testMajorV1SkipsSmallNormalObjectWhenCompositeBridgeHasGap() {
        List<S3ObjectMetadata> previousGap = List.of(
            s3ObjectMetadata(1, 0, 1, 10, Composite),
            s3ObjectMetadata(2, 2, 3, 3, Normal),
            s3ObjectMetadata(3, 3, 4, 10, Composite));
        List<S3ObjectMetadata> nextGap = List.of(
            s3ObjectMetadata(4, 0, 1, 10, Composite),
            s3ObjectMetadata(5, 1, 2, 3, Normal),
            s3ObjectMetadata(6, 3, 4, 10, Composite));
        BiPredicate<List<S3ObjectMetadata>, Integer> objectFilter = getObjectFilter(MAJOR_V1, 4);

        assertFalse(objectFilter.test(previousGap, 1));
        assertFalse(objectFilter.test(nextGap, 1));
    }

    /**
     * Given a small normal object at either edge of the object list, when MAJOR_V1 filters candidates, then it is
     * excluded without attempting to read a missing neighbor.
     */
    @Test
    public void testMajorV1SkipsSmallNormalObjectAtListEdge() {
        List<S3ObjectMetadata> normalFirst = List.of(
            s3ObjectMetadata(1, 0, 1, 3, Normal),
            s3ObjectMetadata(2, 1, 2, 10, Composite));
        List<S3ObjectMetadata> normalLast = List.of(
            s3ObjectMetadata(3, 0, 1, 10, Composite),
            s3ObjectMetadata(4, 1, 2, 3, Normal));
        BiPredicate<List<S3ObjectMetadata>, Integer> objectFilter = getObjectFilter(MAJOR_V1, 4);

        assertFalse(objectFilter.test(normalFirst, 0));
        assertFalse(objectFilter.test(normalLast, 1));
    }

    private List<S3ObjectMetadata> prepareS3ObjectMetadata(int normalObjectNumber, int compositeObjectNumber, int smallObjectNumber,
                                                           int compositeObjectSize, int normalObjectSize, int smallObjectSize) {
        AtomicLong objectNumber = new AtomicLong();
        AtomicLong startOffset = new AtomicLong();
        AtomicLong orderId = new AtomicLong();

        int compositeObjectAttribute = ObjectAttributes.builder().bucket((short) 0).type(Composite).build().attributes();
        int normalObjectAttribute = ObjectAttributes.builder().bucket((short) 0).type(Normal).build().attributes();

        List<S3ObjectMetadata> metadata = new ArrayList<>();

        for (int i = 0; i < compositeObjectNumber; i++) {
            S3ObjectMetadata s3ObjectMetadata = new S3ObjectMetadata(objectNumber.incrementAndGet(),
                S3ObjectType.STREAM,
                List.of(new StreamOffsetRange(streamId, startOffset.get(), startOffset.addAndGet(1024))),
                System.currentTimeMillis(),
                System.currentTimeMillis(),
                compositeObjectSize, orderId.getAndIncrement());
            s3ObjectMetadata
                .setAttributes(compositeObjectAttribute);

            metadata.add(s3ObjectMetadata);
        }

        for (int i = 0; i < normalObjectNumber; i++) {
            S3ObjectMetadata s3ObjectMetadata = new S3ObjectMetadata(objectNumber.incrementAndGet(),
                S3ObjectType.STREAM,
                List.of(new StreamOffsetRange(streamId, startOffset.get(), startOffset.addAndGet(1024))),
                System.currentTimeMillis(),
                System.currentTimeMillis(),
                normalObjectSize, orderId.getAndIncrement());
            s3ObjectMetadata
                .setAttributes(normalObjectAttribute);

            metadata.add(s3ObjectMetadata);
        }

        for (int i = 0; i < smallObjectNumber; i++) {
            S3ObjectMetadata s3ObjectMetadata = new S3ObjectMetadata(objectNumber.incrementAndGet(),
                S3ObjectType.STREAM,
                List.of(new StreamOffsetRange(streamId, startOffset.get(), startOffset.addAndGet(1024))),
                System.currentTimeMillis(),
                System.currentTimeMillis(),
                smallObjectSize, orderId.getAndIncrement());
            s3ObjectMetadata
                .setAttributes(normalObjectAttribute);

            metadata.add(s3ObjectMetadata);
        }

        return metadata;
    }

    @Test
    public void testGroupAndFilterLogic() {
        int majorCompactionObjectThreshold = 4 * 1024 * 1024;
        List<S3ObjectMetadata> metadataList = prepareS3ObjectMetadata(20, 20, 20,
            majorCompactionObjectThreshold, majorCompactionObjectThreshold, 64);
        BiPredicate<List<S3ObjectMetadata>, Integer> objectFilter = getObjectFilter(MAJOR_V1,
            majorCompactionObjectThreshold);
        List<List<S3ObjectMetadata>> groups = group0(metadataList, 10 * majorCompactionObjectThreshold, MAJOR_V1,
            objectFilter);

        // major_v1 compaction small composite object can still be compacted
        assertTrue(groups.stream().flatMap(List::stream)
            .anyMatch(meta -> ObjectAttributes.from(meta.attributes()).type().equals(Composite)));

        // major_v1 compaction no more small normal object
        assertTrue(groups.stream().flatMap(List::stream)
            .filter(meta -> ObjectAttributes.from(meta.attributes()).type().equals(Normal) && meta.objectSize() < majorCompactionObjectThreshold)
            .findAny().isEmpty());


        // major_v1 check disable skip small object logic
        long disableMajorV1CompactionSkipSmallObject = 0;

        objectFilter = getObjectFilter(MAJOR_V1, disableMajorV1CompactionSkipSmallObject);
        groups = group0(metadataList, 10 * majorCompactionObjectThreshold, MAJOR_V1, objectFilter);

        assertTrue(groups.stream().flatMap(List::stream)
            .anyMatch(meta -> ObjectAttributes.from(meta.attributes()).type().equals(Composite)));

        // now the small object should be contained in the major_v1 compaction
        assertTrue(groups.stream().flatMap(List::stream)
            .anyMatch(meta -> ObjectAttributes.from(meta.attributes()).type().equals(Normal) && meta.objectSize() < majorCompactionObjectThreshold));


        // MINOR_V1 should skip composite object
        objectFilter = getObjectFilter(MINOR_V1, majorCompactionObjectThreshold);
        groups = group0(metadataList, 10 * majorCompactionObjectThreshold, MINOR_V1, objectFilter);

        assertTrue(groups.stream().flatMap(List::stream).filter(meta -> ObjectAttributes.from(meta.attributes()).type().equals(Composite))
            .findAny().isEmpty());
    }

    /**
     * Given CLEANUP_V1 candidates with normal objects after a dirty composite,
     * when cleanup groups are selected, then only the first dirty composite is compacted.
     */
    @Test
    public void testCleanupV1OnlyCompactsFirstDirtyCompositeObject() {
        long objectSize = 1024L * 1024 * 1024;
        S3ObjectMetadata dirtyComposite = s3ObjectMetadata(1, 100, 200, objectSize, Composite);
        S3ObjectMetadata followingNormal = s3ObjectMetadata(2, 200, 300, objectSize, Normal);
        S3ObjectMetadata followingComposite = s3ObjectMetadata(3, 300, 400, objectSize, Composite);

        List<List<S3ObjectMetadata>> groups = cleanupV1Groups(List.of(
            dirtyComposite, followingNormal, followingComposite), 170);

        assertEquals(1, groups.size());
        assertEquals(List.of(dirtyComposite), groups.get(0));
    }

    /**
     * Given excluded expired objects, every compaction mode deletes only eligible objects in the same batch.
     */
    @ParameterizedTest
    @EnumSource(StreamObjectCompactor.CompactionType.class)
    void testCompactionFilterExcludesExpiredObjects(StreamObjectCompactor.CompactionType type) throws Exception {
        when(stream.startOffset()).thenReturn(30L);
        when(objectManager.getStreamObjects(anyLong(), anyLong(), anyLong(), anyInt()))
            .thenReturn(CompletableFuture.completedFuture(List.of(
                s3ObjectMetadata(1, 0, 10, 100, Normal),
                s3ObjectMetadata(2, 10, 20, 100, Normal),
                s3ObjectMetadata(3, 20, 30, 100, Normal))));
        when(objectManager.compactStreamObject(any())).thenReturn(CompletableFuture.completedFuture(null));

        builder().objectManager(objectManager).objectStorage(objectStorage).stream(stream)
            .compactionFilter(object -> object.objectId() != 2).build().compact0(type);

        ArgumentCaptor<CompactStreamObjectRequest> request = ArgumentCaptor.forClass(CompactStreamObjectRequest.class);
        verify(objectManager).compactStreamObject(request.capture());
        assertEquals(List.of(1L, 3L), request.getValue().getSourceObjectIds());
        assertEquals(ObjectUtils.NOOP_OBJECT_ID, request.getValue().getObjectId());
    }

    /**
     * Given an excluded living object, physical and composite merges retain separate groups on either side.
     */
    @ParameterizedTest
    @EnumSource(value = StreamObjectCompactor.CompactionType.class, names = {"MINOR", "MAJOR", "MINOR_V1", "MAJOR_V1"})
    void testCompactionFilterPreservesOffsetGaps(StreamObjectCompactor.CompactionType type) throws Exception {
        List<S3ObjectMetadata> objects = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ObjectWriter writer = ObjectWriter.writer(i + 1, objectStorage, Integer.MAX_VALUE, Integer.MAX_VALUE);
            writer.write(streamId, List.of(newRecord(i * 10L, 10, 10)));
            writer.close().get();
            objects.add(s3ObjectMetadata(i + 1, i * 10L, (i + 1) * 10L, writer.size(), Normal));
        }
        when(stream.streamId()).thenReturn(streamId);
        when(stream.confirmOffset()).thenReturn(50L);
        when(objectManager.getStreamObjects(anyLong(), anyLong(), anyLong(), anyInt()))
            .thenReturn(CompletableFuture.completedFuture(objects));
        when(objectManager.prepareObject(anyInt(), anyLong()))
            .thenReturn(CompletableFuture.completedFuture(10L))
            .thenReturn(CompletableFuture.completedFuture(11L));
        when(objectManager.compactStreamObject(any())).thenReturn(CompletableFuture.completedFuture(null));

        builder().objectManager(objectManager).objectStorage(objectStorage).stream(stream)
            .groupSizeThreshold(1024 * 1024).compactionFilter(object -> object.objectId() != 3).build().compact0(type);

        ArgumentCaptor<CompactStreamObjectRequest> request = ArgumentCaptor.forClass(CompactStreamObjectRequest.class);
        verify(objectManager, times(2)).compactStreamObject(request.capture());
        assertEquals(List.of(1L, 2L), request.getAllValues().get(0).getSourceObjectIds());
        assertEquals(List.of(4L, 5L), request.getAllValues().get(1).getSourceObjectIds());
        assertEquals(20L, request.getAllValues().get(0).getEndOffset());
        assertEquals(30L, request.getAllValues().get(1).getStartOffset());
    }

    /**
     * Given an excluded dirty composite, CLEANUP_V1 does not rewrite it or allocate an output object.
     */
    @Test
    void testCompactionFilterExcludesDirtyComposite() throws Exception {
        when(stream.startOffset()).thenReturn(80L);
        when(objectManager.getStreamObjects(anyLong(), anyLong(), anyLong(), anyInt()))
            .thenReturn(CompletableFuture.completedFuture(List.of(
                s3ObjectMetadata(1, 0, 100, 1024L * 1024 * 1024, Composite))));

        builder().objectManager(objectManager).objectStorage(objectStorage).stream(stream)
            .compactionFilter(object -> false).build().compact0(StreamObjectCompactor.CompactionType.CLEANUP_V1);

        verify(objectManager, never()).prepareObject(anyInt(), anyLong());
        verify(objectManager, never()).compactStreamObject(any());
    }

    @Test
    public void testCleanup_byStep() throws ExecutionException, InterruptedException {
        // prepare object
        List<S3ObjectMetadata> objects = new LinkedList<>();
        for (int i = 0; i < 1500; i++) {
            ObjectWriter writer = ObjectWriter.writer(1, objectStorage, Integer.MAX_VALUE, Integer.MAX_VALUE);
            writer.write(streamId, List.of(
                newRecord(i, 1, 1)
            ));
            writer.close().get();
            objects.add(new S3ObjectMetadata(i, S3ObjectType.STREAM, List.of(new StreamOffsetRange(streamId, i, i + 1)),
                System.currentTimeMillis(), System.currentTimeMillis(), writer.size(), 1));
        }

        when(objectManager.getStreamObjects(eq(streamId), eq(0L), eq(1500L), eq(Integer.MAX_VALUE)))
            .thenReturn(CompletableFuture.completedFuture(objects));
        AtomicLong nextObjectId = new AtomicLong(1501);
        doAnswer(invocationOnMock -> CompletableFuture.completedFuture(nextObjectId.getAndIncrement())).when(objectManager).prepareObject(anyInt(), anyLong());
        when(objectManager.compactStreamObject(any())).thenReturn(CompletableFuture.completedFuture(null));
        when(stream.streamId()).thenReturn(streamId);
        when(stream.startOffset()).thenReturn(1450L);
        when(stream.confirmOffset()).thenReturn(1500L);

        StreamObjectCompactor task = builder().objectManager(objectManager).objectStorage(objectStorage)
            .groupSizeThreshold(1024 * 1024 * 1024).stream(stream).dataBlockGroupSizeThreshold(1).build();
        task.compact(CLEANUP);

        ArgumentCaptor<CompactStreamObjectRequest> ac = ArgumentCaptor.forClass(CompactStreamObjectRequest.class);
        verify(objectManager, times(2)).compactStreamObject(ac.capture());
        CompactStreamObjectRequest clean = ac.getAllValues().get(0);
        assertEquals(ObjectUtils.NOOP_OBJECT_ID, clean.getObjectId());
        assertEquals(LongStream.range(0, EXPIRED_OBJECTS_CLEAN_UP_STEP).boxed().collect(Collectors.toList()), clean.getSourceObjectIds());

        clean = ac.getAllValues().get(1);
        assertEquals(ObjectUtils.NOOP_OBJECT_ID, clean.getObjectId());
        assertEquals(LongStream.range(EXPIRED_OBJECTS_CLEAN_UP_STEP, 1450).boxed().collect(Collectors.toList()), clean.getSourceObjectIds());
    }

    @Test
    public void testCompactByCompositeObject() throws ExecutionException, InterruptedException {
        // TODO: add test when MemoryObjectStorage is ready
        List<S3ObjectMetadata> metadataList = prepareData();
        // composite compact two normal objects
        CompactByCompositeObject compact = new CompactByCompositeObject(streamId, 0L, 0L, metadataList.subList(0, 2), 5, objectStorage);
        CompactStreamObjectRequest req = compact.compact(() -> false).get();
        assertEquals(ObjectAttributes.Type.Composite, ObjectAttributes.from(req.getAttributes()).type());
        assertEquals(DATA_BUCKET_ID, ObjectAttributes.from(req.getAttributes()).bucket());
        assertEquals(5, req.getObjectId());
        assertEquals(streamId, req.getStreamId());
        assertEquals(10L, req.getStartOffset());
        assertEquals(18L, req.getEndOffset());
        assertEquals(List.of(1L, 2L), req.getSourceObjectIds());
        assertEquals(List.of(KEEP_DATA, KEEP_DATA), req.getOperations());

        S3ObjectMetadata object5Metadata = new S3ObjectMetadata(5, req.getAttributes());
        CompositeObjectReader reader = CompositeObject.reader(object5Metadata, objectStorage);
        List<DataBlockIndex> indexes = reader.basicObjectInfo().get().indexBlock().indexes();
        Assertions.assertEquals(4, indexes.size());
        Assertions.assertEquals(List.of(10L, 11L, 12L),
            reader.read(indexes.get(0)).get().records().stream().map(StreamRecordBatch::getBaseOffset).collect(Collectors.toList())
        );
        Assertions.assertEquals(List.of(13L, 14L, 15L),
            reader.read(indexes.get(1)).get().records().stream().map(StreamRecordBatch::getBaseOffset).collect(Collectors.toList())
        );
        Assertions.assertEquals(List.of(16L),
            reader.read(indexes.get(2)).get().records().stream().map(StreamRecordBatch::getBaseOffset).collect(Collectors.toList())
        );
        Assertions.assertEquals(List.of(17L),
            reader.read(indexes.get(3)).get().records().stream().map(StreamRecordBatch::getBaseOffset).collect(Collectors.toList())
        );

        // object-6: offset 18
        ObjectWriter writer = ObjectWriter.writer(6, objectStorage, Integer.MAX_VALUE, Integer.MAX_VALUE);
        writer.write(233L, List.of(
            newRecord(18L, 1, 1024)
        ));
        writer.close().get();
        S3ObjectMetadata object6Metadata = new S3ObjectMetadata(6, S3ObjectType.STREAM, List.of(new StreamOffsetRange(streamId, 18, 19)),
            System.currentTimeMillis(), System.currentTimeMillis(), writer.size(), 6);
        object6Metadata.setAttributes(ObjectAttributes.builder().bucket(DATA_BUCKET_ID).build().attributes());

        // compact object5 and object6, expect the composite object contains 16 ~ 18 and delete object1
        compact = new CompactByCompositeObject(streamId, 0L, 17L, List.of(object5Metadata, object6Metadata), 7, objectStorage);
        req = compact.compact(() -> false).get();
        assertEquals(ObjectAttributes.Type.Composite, ObjectAttributes.from(req.getAttributes()).type());
        assertEquals(DATA_BUCKET_ID, ObjectAttributes.from(req.getAttributes()).bucket());
        assertEquals(7, req.getObjectId());
        assertEquals(16L, req.getStartOffset());
        assertEquals(19L, req.getEndOffset());
        assertEquals(List.of(5L, 6L), req.getSourceObjectIds());
        assertEquals(List.of(DELETE, KEEP_DATA), req.getOperations());
        assertFalse(objectStorage.contains(ObjectUtils.genKey(0, 1L)));
        S3ObjectMetadata object7Metadata = new S3ObjectMetadata(7, req.getAttributes());
        reader = CompositeObject.reader(object7Metadata, objectStorage);
        indexes = reader.basicObjectInfo().get().indexBlock().indexes();
        Assertions.assertEquals(3, indexes.size());
        Assertions.assertEquals(List.of(16L),
            reader.read(indexes.get(0)).get().records().stream().map(StreamRecordBatch::getBaseOffset).collect(Collectors.toList())
        );
        Assertions.assertEquals(List.of(17L),
            reader.read(indexes.get(1)).get().records().stream().map(StreamRecordBatch::getBaseOffset).collect(Collectors.toList())
        );
        Assertions.assertEquals(List.of(18L),
            reader.read(indexes.get(2)).get().records().stream().map(StreamRecordBatch::getBaseOffset).collect(Collectors.toList())
        );
    }

    StreamRecordBatch newRecord(long offset, int count, int payloadSize) {
        return StreamRecordBatch.of(streamId, 0, offset, count, TestUtils.random(payloadSize), DefaultByteBufSupplier.INSTANCE);
    }

    private S3ObjectMetadata s3ObjectMetadata(long objectId, long startOffset, long endOffset, long objectSize,
        ObjectAttributes.Type objectType) {
        S3ObjectMetadata metadata = new S3ObjectMetadata(objectId, S3ObjectType.STREAM,
            List.of(new StreamOffsetRange(streamId, startOffset, endOffset)),
            System.currentTimeMillis(), System.currentTimeMillis(), objectSize, objectId);
        metadata.setAttributes(ObjectAttributes.builder().bucket((short) 0).type(objectType).build().attributes());
        return metadata;
    }
}
