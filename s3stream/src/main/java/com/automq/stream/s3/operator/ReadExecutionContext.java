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

package com.automq.stream.s3.operator;

import com.automq.stream.utils.ThreadUtils;
import com.automq.stream.utils.Threads;
import com.automq.stream.utils.threads.EventLoop;

import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

/**
 * Process-owned read dispatch, timers and callback threads for a storage workload.
 * Storage clients borrow these daemon threads and never shut them down, allowing late GET
 * completions to release buffers after a client closes. Block-cache and background reads
 * have separate threads so their batching and synchronous continuations cannot hold up WAL reads
 * or each other. Router produce reads use dedicated storage clients borrowing their own context.
 * Background threads also serve compaction metadata and index reads.
 */
public enum ReadExecutionContext {
    SHARED("s3-read", Threads.COMMON_SCHEDULER),
    ROUTER_PRODUCE("s3-router-produce-read", Executors.newSingleThreadScheduledExecutor(
        ThreadUtils.createThreadFactory("s3-router-produce-read-timer", true))),
    BLOCK_CACHE("s3-block-cache-read", Executors.newSingleThreadScheduledExecutor(
        ThreadUtils.createThreadFactory("s3-block-cache-read-timer", true))),
    BACKGROUND("s3-background-read", Executors.newSingleThreadScheduledExecutor(
        ThreadUtils.createThreadFactory("s3-background-read-timer", true)));

    private final EventLoop eventLoop;
    private final Executor callbacks;
    private final ScheduledExecutorService scheduler;

    ReadExecutionContext(String prefix, ScheduledExecutorService scheduler) {
        this.eventLoop = new EventLoop(prefix + "-event-loop", true);
        this.callbacks = Executors.newSingleThreadExecutor(
            ThreadUtils.createThreadFactory(prefix + "-callback", true));
        this.scheduler = scheduler;
    }

    EventLoop eventLoop() {
        return eventLoop;
    }

    Executor callbacks() {
        return callbacks;
    }

    ScheduledExecutorService scheduler() {
        return scheduler;
    }
}
