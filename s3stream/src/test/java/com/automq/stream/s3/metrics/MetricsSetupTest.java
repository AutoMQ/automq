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

package com.automq.stream.s3.metrics;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Constructor;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.Meter;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A metric setup may call into a class whose static initializer is running on another thread
 * (a LazyLongCounter factory lambda). That thread may be creating metrics too, so a setup must
 * never run while holding a lock that metric creation needs.
 */
@Tag("S3Unit")
class MetricsSetupTest {
    private static final long TIMEOUT_SECONDS = 10;

    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final CountDownLatch release = new CountDownLatch(1);

    @AfterEach
    void tearDown() {
        release.countDown();
        executor.shutdownNow();
    }

    /** A metric created while another thread is inside a setup callback must not wait for it. */
    @Test
    void registrationShouldNotWaitForAnotherSetupCallback() throws Exception {
        Metrics metrics = newMetrics();
        metrics.setup(meter(), new MetricsConfig());
        CountDownLatch inCallback = new CountDownLatch(1);

        Future<?> owner = executor.submit(() -> metrics.counter(blockingFactory(inCallback)));
        assertTrue(inCallback.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));

        executor.submit(() -> metrics.longGauge("other_gauge", "test", "count"))
            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        release.countDown();
        owner.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    /** Metric creation must not wait while setup() runs a queued callback that is blocked. */
    @Test
    void registrationShouldNotWaitForQueuedSetupCallback() throws Exception {
        Metrics metrics = newMetrics();
        CountDownLatch inCallback = new CountDownLatch(1);
        metrics.counter(blockingFactory(inCallback));

        Future<?> setup = executor.submit(() -> metrics.setup(meter(), new MetricsConfig()));
        assertTrue(inCallback.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));

        executor.submit(() -> metrics.histogram("other_histogram", "test", "ms"))
            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        release.countDown();
        setup.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    /** After setup, a metric is set up by the thread that creates it, never by another thread. */
    @Test
    void metricCreatedAfterSetupShouldSetUpOnCreatingThread() throws Exception {
        Metrics metrics = newMetrics();
        metrics.setup(meter(), new MetricsConfig());
        AtomicReference<Thread> setupThread = new AtomicReference<>();

        Thread creator = executor.submit(() -> {
            metrics.counter(meter -> {
                setupThread.set(Thread.currentThread());
                return meter.counterBuilder("owner_counter").build();
            });
            return Thread.currentThread();
        }).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        assertSame(creator, setupThread.get());
    }

    /** A failing queued setup must not stop setup() from setting up the metrics queued after it. */
    @Test
    void failingQueuedSetupShouldNotSkipLaterSetups() throws Exception {
        Metrics metrics = newMetrics();
        AtomicBoolean laterSetUp = new AtomicBoolean(false);
        metrics.counter(meter -> {
            throw new IllegalStateException("factory failed");
        });
        metrics.counter(meter -> {
            laterSetUp.set(true);
            return meter.counterBuilder("later_counter").build();
        });

        metrics.setup(meter(), new MetricsConfig());

        assertTrue(laterSetUp.get());
    }

    private Function<Meter, LongCounter> blockingFactory(CountDownLatch inCallback) {
        return meter -> {
            inCallback.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return meter.counterBuilder("blocking_counter").build();
        };
    }

    private static Metrics newMetrics() throws Exception {
        Constructor<Metrics> constructor = Metrics.class.getDeclaredConstructor();
        constructor.setAccessible(true);
        return constructor.newInstance();
    }

    private static Meter meter() {
        return OpenTelemetry.noop().getMeter("metrics-setup-test");
    }
}
