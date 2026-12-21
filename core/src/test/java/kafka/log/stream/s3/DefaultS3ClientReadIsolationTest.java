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

package kafka.log.stream.s3;

import com.automq.stream.s3.Config;
import com.automq.stream.s3.operator.ObjectStorage;
import com.automq.stream.s3.operator.ObjectStorageFactory;
import com.automq.stream.s3.operator.ReadExecutionContext;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Answers.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

@Tag("S3Unit")
class DefaultS3ClientReadIsolationTest {
    /** Broker block-cache storage explicitly selects its dedicated read execution context. */
    @Test
    void mainStorageUsesBlockCacheContext() {
        try (MockedConstruction<ObjectStorageFactory.Builder> builders = mockConstruction(ObjectStorageFactory.Builder.class,
            withSettings().defaultAnswer(RETURNS_SELF),
            (builder, context) -> when(builder.build()).thenReturn(mock(ObjectStorage.class)))) {
            DefaultS3Client client = new DefaultS3Client(null, new Config());
            client.newMainObjectStorage();
            assertEquals(1, builders.constructed().size());
            verify(builders.constructed().get(0)).readExecutionContext(ReadExecutionContext.BLOCK_CACHE);
        }
    }

    /** Compaction and other background readers explicitly select their dedicated read workers. */
    @Test
    void backgroundStorageUsesBackgroundContext() {
        try (MockedConstruction<ObjectStorageFactory.Builder> builders = mockConstruction(ObjectStorageFactory.Builder.class,
            withSettings().defaultAnswer(RETURNS_SELF),
            (builder, context) -> when(builder.build()).thenReturn(mock(ObjectStorage.class)))) {
            DefaultS3Client client = new DefaultS3Client(null, new Config());
            client.newBackgroundObjectStorage();
            assertEquals(1, builders.constructed().size());
            verify(builders.constructed().get(0)).readExecutionContext(ReadExecutionContext.BACKGROUND);
        }
    }
}
