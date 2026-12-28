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
package com.automq.stream.s3.wal.impl.object;

import com.automq.stream.s3.DefaultByteBufSupplier;
import com.automq.stream.s3.model.StreamRecordBatch;
import com.automq.stream.s3.operator.ObjectStorage;
import com.automq.stream.s3.wal.common.RecordHeader;
import com.automq.stream.s3.wal.impl.DefaultRecordOffset;
import com.automq.stream.s3.wal.util.WALUtil;
import com.automq.stream.utils.Time;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Verifies ownership of decoded records across batch-read completion and failure. */
@Tag("S3Unit")
@Timeout(15)
public class DefaultReaderBatchCleanupTest {
    /** A later invalid record must not retain the buffer of an earlier decoded record. */
    @Test
    public void testLaterInvalidRecordReleasesEarlierRecord() throws Exception {
        ByteBuf response = records(true);
        try {
            ExecutionException ex = assertThrows(ExecutionException.class, () -> read(response).get(5, TimeUnit.SECONDS));
            assertTrue(ex.getCause() instanceof IllegalStateException);
            assertEquals(0, response.refCnt());
        } finally {
            if (response.refCnt() > 0) {
                response.release(response.refCnt());
            }
        }
    }

    /** Successful records remain owned by the caller until the caller releases them. */
    @Test
    public void testSuccessfulRecordsRemainAvailableUntilReleased() throws Exception {
        ByteBuf response = records(false);
        List<StreamRecordBatch> batches = null;
        try {
            batches = read(response).get(5, TimeUnit.SECONDS);
            assertEquals(2, batches.size());
            assertEquals(0, batches.get(0).getBaseOffset());
            assertEquals(1, batches.get(1).getBaseOffset());
            assertTrue(response.refCnt() > 0);
        } finally {
            if (batches != null) {
                batches.forEach(StreamRecordBatch::release);
            }
        }
        assertEquals(0, response.refCnt());
    }

    /** A trim marker already released during decoding must not be released again after a later error. */
    @Test
    public void testTrimMarkerBeforeInvalidRecord() throws Exception {
        ByteBuf response = records(true, true);
        try {
            ExecutionException ex = assertThrows(ExecutionException.class, () -> read(response).get(5, TimeUnit.SECONDS));
            assertTrue(ex.getCause() instanceof IllegalStateException);
            assertEquals(0, response.refCnt());
        } finally {
            if (response.refCnt() > 0) {
                response.release(response.refCnt());
            }
        }
    }

    /** Failure in a second object releases both prior records in that object and the successful first object. */
    @Test
    public void testFailureInSecondObjectReleasesAllRecords() throws Exception {
        ByteBuf first = records(false);
        ByteBuf second = records(true);
        ObjectStorage storage = mock(ObjectStorage.class);
        String prefix = ObjectUtils.nodePrefix("cluster", 1001, null);
        long aligned = ObjectUtils.DATA_FILE_ALIGN_SIZE;
        String firstKey = ObjectUtils.genObjectPathV1(prefix, 42, 0);
        String secondKey = ObjectUtils.genObjectPathV1(prefix, 42, aligned);
        when(storage.list(prefix)).thenReturn(CompletableFuture.completedFuture(List.of(
            new ObjectStorage.ObjectInfo((short) 7, firstKey, 0, first.readableBytes()),
            new ObjectStorage.ObjectInfo((short) 7, secondKey, 0, second.readableBytes()))));
        when(storage.rangeRead(any(), anyString(), anyLong(), anyLong())).thenAnswer(invocation ->
            CompletableFuture.completedFuture(firstKey.equals(invocation.getArgument(1)) ? first : second));
        ObjectWALConfig config = ObjectWALConfig.builder().withURI("7@s3://wal?version=0")
            .withClusterId("cluster").withNodeId(1001).withEpoch(42).withManualMode(true).build();
        DefaultReader reader = new DefaultReader(storage, config, Time.SYSTEM);
        try {
            ExecutionException ex = assertThrows(ExecutionException.class, () -> reader.get(DefaultRecordOffset.of(42, 0, 0),
                DefaultRecordOffset.of(42, aligned + second.readableBytes(), 0)).get(5, TimeUnit.SECONDS));
            assertTrue(ex.getCause() instanceof IllegalStateException);
            assertEquals(0, first.refCnt());
            assertEquals(0, second.refCnt());
        } finally {
            if (first.refCnt() > 0) {
                first.release(first.refCnt());
            }
            if (second.refCnt() > 0) {
                second.release(second.refCnt());
            }
        }
    }

    private static CompletableFuture<List<StreamRecordBatch>> read(ByteBuf response) {
        ObjectStorage storage = mock(ObjectStorage.class);
        String prefix = ObjectUtils.nodePrefix("cluster", 1001, null);
        String key = ObjectUtils.genObjectPathV1(prefix, 42, 0);
        when(storage.list(prefix)).thenReturn(CompletableFuture.completedFuture(
            List.of(new ObjectStorage.ObjectInfo((short) 7, key, 0, response.readableBytes()))));
        when(storage.rangeRead(any(), anyString(), anyLong(), anyLong())).thenReturn(CompletableFuture.completedFuture(response));
        ObjectWALConfig config = ObjectWALConfig.builder().withURI("7@s3://wal?version=0")
            .withClusterId("cluster").withNodeId(1001).withEpoch(42).withManualMode(true).build();
        DefaultReader reader = new DefaultReader(storage, config, Time.SYSTEM);
        return reader.get(DefaultRecordOffset.of(42, 0, 0), DefaultRecordOffset.of(42, response.readableBytes(), 0));
    }

    private static ByteBuf records(boolean corruptSecond) {
        return records(corruptSecond, false);
    }

    private static ByteBuf records(boolean corruptSecond, boolean trimFirst) {
        ByteBuf result = Unpooled.buffer();
        for (int i = trimFirst ? -1 : 0; i < 2; i++) {
            StreamRecordBatch batch = i < 0
                ? StreamRecordBatch.of(-1, -1, 0, 0, Unpooled.EMPTY_BUFFER, DefaultByteBufSupplier.INSTANCE)
                : StreamRecordBatch.of(7, 0, i, 1, Unpooled.buffer(4).writeInt(i), DefaultByteBufSupplier.INSTANCE);
            ByteBuf header = WALUtil.generateHeader(batch.encoded(), Unpooled.buffer(RecordHeader.RECORD_HEADER_SIZE), 0, result.writerIndex());
            if (corruptSecond && i == 1) {
                header.setInt(0, 0);
            }
            result.writeBytes(header);
            result.writeBytes(batch.encoded());
            header.release();
            batch.release();
        }
        return result;
    }
}
