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

package com.automq.stream.s3;

import com.automq.stream.api.AppendResult;
import com.automq.stream.api.RecordBatch;
import com.automq.stream.api.exceptions.StreamClientException;
import com.automq.stream.s3.model.StreamRecordBatch;
import com.automq.stream.s3.streams.StreamManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Tag("S3Unit")
@Timeout(10)
class S3StreamForceCloseEscalationTest {
    private Storage storage;
    private StreamManager manager;
    private S3Stream stream;

    @BeforeEach
    void setup() {
        storage = mock(Storage.class);
        manager = mock(StreamManager.class);
        stream = S3Stream.create(233L, 1L, 100L, 233L, storage, manager);
    }

    /** An existing graceful close must switch to forced draining without waiting for a pending trim. */
    @Test
    void forceCloseEscalatesPendingTrim() throws Exception {
        CompletableFuture<Void> controllerTrim = new CompletableFuture<>();
        when(manager.trimStream(233L, 1L, 150L)).thenReturn(controllerTrim);
        when(storage.forceUpload(233L)).thenReturn(CompletableFuture.completedFuture(null));
        when(manager.closeStream(233L, 1L)).thenReturn(CompletableFuture.completedFuture(null));
        CompletableFuture<Void> trim = stream.trim(150L);
        CompletableFuture<Void> close = stream.close(false);
        try {
            assertFalse(close.isDone());
            assertSame(close, stream.close(true));
            close.get(1, TimeUnit.SECONDS);
            assertFalse(trim.isDone());
            assertSame(close, stream.close(true));
            verify(storage, times(1)).forceUpload(233L);
            verify(manager, times(1)).closeStream(233L, 1L);
        } finally {
            controllerTrim.complete(null);
            trim.get(1, TimeUnit.SECONDS);
        }
    }

    /** A graceful close still waits for the underlying trim when no escalation is requested. */
    @Test
    void gracefulCloseWaitsForTrim() throws Exception {
        CompletableFuture<Void> controllerTrim = new CompletableFuture<>();
        when(manager.trimStream(233L, 1L, 150L)).thenReturn(controllerTrim);
        when(storage.forceUpload(233L)).thenReturn(CompletableFuture.completedFuture(null));
        when(manager.closeStream(233L, 1L)).thenReturn(CompletableFuture.completedFuture(null));
        CompletableFuture<Void> trim = stream.trim(150L);
        CompletableFuture<Void> close = stream.close(false);
        try {
            assertFalse(close.isDone());
            verify(storage, never()).forceUpload(233L);
            controllerTrim.complete(null);
            trim.get(1, TimeUnit.SECONDS);
            close.get(1, TimeUnit.SECONDS);
            verify(storage, times(1)).forceUpload(233L);
        } finally {
            controllerTrim.complete(null);
        }
    }

    /** Escalation retains the existing behavior of failing a pending append before closing. */
    @Test
    void forceCloseFailsPendingAppend() throws Exception {
        CompletableFuture<Void> appendIO = new CompletableFuture<>();
        when(storage.append(any(), any())).thenAnswer(call -> {
            StreamRecordBatch record = call.getArgument(1);
            appendIO.whenComplete((unused, error) -> record.release());
            return appendIO;
        });
        when(storage.forceUpload(233L)).thenReturn(CompletableFuture.completedFuture(null));
        when(manager.closeStream(233L, 1L)).thenReturn(CompletableFuture.completedFuture(null));
        RecordBatch record = mock(RecordBatch.class);
        when(record.count()).thenReturn(1);
        when(record.rawPayload()).thenReturn(ByteBuffer.wrap(new byte[] {1}));
        CompletableFuture<AppendResult> append = stream.append(record);
        CompletableFuture<Void> close = stream.close(false);
        try {
            assertFalse(close.isDone());
            assertSame(close, stream.close(true));
            close.get(1, TimeUnit.SECONDS);
            ExecutionException error = assertThrows(ExecutionException.class, () -> append.get(1, TimeUnit.SECONDS));
            assertTrue(error.getCause() instanceof StreamClientException);
            verify(storage, times(1)).forceUpload(233L);
        } finally {
            appendIO.complete(null);
        }
    }

    /** Escalation cannot bypass force upload or controller close after the drain has completed. */
    @Test
    void forceCloseStillWaitsForUploadAndController() throws Exception {
        CompletableFuture<Void> upload = new CompletableFuture<>();
        CompletableFuture<Void> controllerClose = new CompletableFuture<>();
        when(storage.forceUpload(233L)).thenReturn(upload);
        when(manager.closeStream(233L, 1L)).thenReturn(controllerClose);
        CompletableFuture<Void> close = stream.close(false);
        try {
            assertFalse(close.isDone());
            assertSame(close, stream.close(true));
            assertFalse(close.isDone());
            verify(manager, never()).closeStream(233L, 1L);
            upload.complete(null);
            verify(manager, times(1)).closeStream(233L, 1L);
            assertFalse(close.isDone());
            assertSame(close, stream.close(true));
            assertFalse(close.isDone());
            controllerClose.complete(null);
            close.get(1, TimeUnit.SECONDS);
            verify(storage, times(1)).forceUpload(233L);
        } finally {
            upload.complete(null);
            controllerClose.complete(null);
        }
    }

    /** Escalation drains the original trim wait while still failing an outstanding append. */
    @Test
    void forceCloseEscalatesPendingAppendAndTrim() throws Exception {
        CompletableFuture<Void> appendIO = new CompletableFuture<>();
        CompletableFuture<Void> controllerTrim = new CompletableFuture<>();
        when(storage.append(any(), any())).thenAnswer(call -> {
            StreamRecordBatch record = call.getArgument(1);
            appendIO.whenComplete((unused, error) -> record.release());
            return appendIO;
        });
        when(manager.trimStream(233L, 1L, 150L)).thenReturn(controllerTrim);
        when(storage.forceUpload(233L)).thenReturn(CompletableFuture.completedFuture(null));
        when(manager.closeStream(233L, 1L)).thenReturn(CompletableFuture.completedFuture(null));
        RecordBatch record = mock(RecordBatch.class);
        when(record.count()).thenReturn(1);
        when(record.rawPayload()).thenReturn(ByteBuffer.wrap(new byte[] {1}));
        CompletableFuture<AppendResult> append = stream.append(record);
        CompletableFuture<Void> trim = stream.trim(150L);
        CompletableFuture<Void> close = stream.close(false);
        try {
            assertFalse(close.isDone());
            assertSame(close, stream.close(true));
            close.get(1, TimeUnit.SECONDS);
            ExecutionException error = assertThrows(ExecutionException.class, () -> append.get(1, TimeUnit.SECONDS));
            assertTrue(error.getCause() instanceof StreamClientException);
            assertFalse(trim.isDone());
            verify(storage, times(1)).forceUpload(233L);
            verify(manager, times(1)).closeStream(233L, 1L);
        } finally {
            appendIO.complete(null);
            controllerTrim.complete(null);
            trim.get(1, TimeUnit.SECONDS);
        }
    }

    /** Synchronous reentry from force upload returns the already published close future. */
    @Test
    void closeFutureIsPublishedBeforeSynchronousReentry() throws Exception {
        AtomicInteger uploads = new AtomicInteger();
        AtomicReference<CompletableFuture<Void>> reentered = new AtomicReference<>();
        when(storage.forceUpload(233L)).thenAnswer(call -> {
            if (uploads.incrementAndGet() == 1) {
                reentered.set(stream.close(false));
            }
            return CompletableFuture.completedFuture(null);
        });
        when(manager.closeStream(233L, 1L)).thenReturn(CompletableFuture.completedFuture(null));

        CompletableFuture<Void> close = stream.close(false);

        assertSame(close, reentered.get());
        close.get(1, TimeUnit.SECONDS);
        verify(storage, times(1)).forceUpload(233L);
        verify(manager, times(1)).closeStream(233L, 1L);
    }

    /** Completing an outstanding trim must not require a write lock held by another reader. */
    @Test
    void completionDoesNotWaitForWriteLockWhileReadLockHeld() throws Exception {
        CompletableFuture<Void> controllerTrim = new CompletableFuture<>();
        when(manager.trimStream(233L, 1L, 150L)).thenReturn(controllerTrim);
        when(storage.forceUpload(233L)).thenReturn(CompletableFuture.completedFuture(null));
        when(manager.closeStream(233L, 1L)).thenReturn(CompletableFuture.completedFuture(null));
        CompletableFuture<Void> trim = stream.trim(150L);
        CompletableFuture<Void> close = stream.close(false);
        assertFalse(close.isDone());
        Field field = S3Stream.class.getDeclaredField("readLock");
        field.setAccessible(true);
        Lock readLock = (Lock) field.get(stream);
        readLock.lock();
        CompletableFuture<Void> complete = CompletableFuture.runAsync(() -> controllerTrim.complete(null));
        try {
            complete.get(1, TimeUnit.SECONDS);
            close.get(1, TimeUnit.SECONDS);
            trim.get(1, TimeUnit.SECONDS);
        } finally {
            readLock.unlock();
            controllerTrim.complete(null);
            complete.get(2, TimeUnit.SECONDS);
        }
    }
}
