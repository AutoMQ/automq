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

package kafka.automq.zerozone;

import org.apache.kafka.controller.stream.RouterChannelEpoch;
import org.apache.kafka.image.loader.MetadataListener;

public interface RouterChannelProvider extends MetadataListener {

    RouterChannel channel();

    /** Returns the existing channel for replay and other non-produce reads. */
    default RouterChannel readOnlyChannel(int node) {
        return readOnlyChannel(node, false);
    }

    /**
     * Returns a channel for the node, isolating produce reads in dedicated read-only WALs
     * and per-bucket storage clients when producePath is true, including for the local node.
     */
    RouterChannel readOnlyChannel(int node, boolean producePath);

    RouterChannelEpoch epoch();

    void addEpochListener(EpochListener listener);

    void close();

    interface EpochListener {
        void onNewEpoch(RouterChannelEpoch epoch);
    }
}
