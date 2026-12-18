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

package com.automq.stream.utils;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("S3Unit")
class FutureUtilTimeoutIsolationTest {
    /** A timeout must complete only the returned future, leaving a later source outcome intact. */
    @ParameterizedTest(name = "lateFailure={0}")
    @ValueSource(booleans = {false, true})
    void timeoutDoesNotCompleteSource(boolean lateFailure) throws Exception {
        CompletableFuture<String> source = new CompletableFuture<>();
        CompletableFuture<String> waiting = FutureUtil.timeoutAndSilence(source, 20, TimeUnit.MILLISECONDS);

        assertNull(waiting.get(5, TimeUnit.SECONDS));
        assertFalse(source.isDone());
        if (lateFailure) {
            RuntimeException failure = new IllegalStateException("late failure");
            assertTrue(source.completeExceptionally(failure));
            assertSame(failure, assertThrows(CompletionException.class, source::join).getCause());
        } else {
            assertTrue(source.complete("late value"));
            assertEquals("late value", source.join());
        }
    }

    /** Source success and failure before the deadline are forwarded or silenced without changing the source. */
    @Test
    void sourceCompletionBeforeTimeout() throws Exception {
        CompletableFuture<String> success = new CompletableFuture<>();
        CompletableFuture<String> failure = new CompletableFuture<>();
        CompletableFuture<String> successfulWait = FutureUtil.timeoutAndSilence(success, 10, TimeUnit.SECONDS);
        CompletableFuture<String> failedWait = FutureUtil.timeoutAndSilence(failure, 10, TimeUnit.SECONDS);
        RuntimeException error = new IllegalStateException("source failure");

        success.complete("value");
        failure.completeExceptionally(error);

        assertEquals("value", successfulWait.get(1, TimeUnit.SECONDS));
        assertNull(failedWait.get(1, TimeUnit.SECONDS));
        assertEquals("value", success.join());
        assertSame(error, assertThrows(CompletionException.class, failure::join).getCause());
    }

    /** Already-completed source futures retain their value or original failure. */
    @Test
    void alreadyCompletedSources() throws Exception {
        RuntimeException error = new IllegalArgumentException("source failure");
        CompletableFuture<String> success = CompletableFuture.completedFuture("value");
        CompletableFuture<String> failure = CompletableFuture.failedFuture(error);

        assertEquals("value", FutureUtil.timeoutAndSilence(success, 1, TimeUnit.SECONDS).get(1, TimeUnit.SECONDS));
        assertNull(FutureUtil.timeoutAndSilence(failure, 1, TimeUnit.SECONDS).get(1, TimeUnit.SECONDS));
        assertEquals("value", success.join());
        assertSame(error, assertThrows(CompletionException.class, failure::join).getCause());
    }

    /** Force-completing the returned future must not force-complete the underlying request. */
    @Test
    void completingWaitExceptionallyDoesNotCompleteSource() {
        CompletableFuture<String> source = new CompletableFuture<>();
        CompletableFuture<String> waiting = FutureUtil.timeoutAndSilence(source, 10, TimeUnit.SECONDS);
        RuntimeException failure = new IllegalStateException("force close");

        assertTrue(waiting.completeExceptionally(failure));
        assertFalse(source.isDone());
        assertTrue(source.complete("value"));
        assertEquals("value", source.join());
        assertSame(failure, assertThrows(CompletionException.class, waiting::join).getCause());
    }

    /** Cancellation of a source is silenced for the waiter while remaining visible on the source. */
    @Test
    void sourceCancellationIsSilenced() throws Exception {
        CompletableFuture<String> source = new CompletableFuture<>();
        CompletableFuture<String> waiting = FutureUtil.timeoutAndSilence(source, 10, TimeUnit.SECONDS);

        assertTrue(source.cancel(false));
        assertNull(waiting.get(1, TimeUnit.SECONDS));
        assertTrue(source.isCancelled());
    }

    /** Cancelling the returned waiter must not cancel the underlying request. */
    @Test
    void cancellingWaitDoesNotCancelSource() {
        CompletableFuture<String> source = new CompletableFuture<>();
        CompletableFuture<String> waiting = FutureUtil.timeoutAndSilence(source, 10, TimeUnit.SECONDS);

        assertTrue(waiting.cancel(false));
        assertFalse(source.isDone());
        assertTrue(source.complete("value"));
        assertEquals("value", source.join());
        assertTrue(waiting.isCancelled());
    }

    /** Each source in the stream remains independent when one source times out. */
    @Test
    void streamTimeoutLeavesSourcesUntouched() throws Exception {
        CompletableFuture<String> completed = CompletableFuture.completedFuture("ready");
        CompletableFuture<String> pending = new CompletableFuture<>();
        List<CompletableFuture<?>> waiting = FutureUtil.timeoutAndSilence(
            Stream.<CompletableFuture<?>>of(completed, pending), 20, TimeUnit.MILLISECONDS);

        assertEquals("ready", waiting.get(0).get(5, TimeUnit.SECONDS));
        assertNull(waiting.get(1).get(5, TimeUnit.SECONDS));
        assertFalse(pending.isDone());
        assertTrue(pending.complete("later"));
        assertEquals("later", pending.join());
    }
}
