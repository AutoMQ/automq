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

package org.apache.kafka.controller;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.CloseStreamsRequestData;
import org.apache.kafka.common.message.CloseStreamsRequestData.CloseStreamRequest;
import org.apache.kafka.common.message.CommitStreamObjectRequestData;
import org.apache.kafka.common.message.CommitStreamObjectResponseData;
import org.apache.kafka.common.message.CreateStreamsRequestData;
import org.apache.kafka.common.message.CreateStreamsRequestData.CreateStreamRequest;
import org.apache.kafka.common.message.CreateStreamsResponseData;
import org.apache.kafka.common.message.DeleteStreamsRequestData;
import org.apache.kafka.common.message.DeleteStreamsRequestData.DeleteStreamRequest;
import org.apache.kafka.common.message.DeleteStreamsResponseData;
import org.apache.kafka.common.message.GetOpeningStreamsRequestData;
import org.apache.kafka.common.message.OpenStreamsRequestData;
import org.apache.kafka.common.message.OpenStreamsRequestData.OpenStreamRequest;
import org.apache.kafka.common.message.PrepareS3ObjectRequestData;
import org.apache.kafka.common.message.PrepareS3ObjectResponseData;
import org.apache.kafka.common.metadata.AbortTransactionRecord;
import org.apache.kafka.common.metadata.BeginTransactionRecord;
import org.apache.kafka.common.metadata.EndTransactionRecord;
import org.apache.kafka.common.metadata.FeatureLevelRecord;
import org.apache.kafka.common.metadata.KVRecord;
import org.apache.kafka.common.metadata.NoOpRecord;
import org.apache.kafka.common.metadata.RemoveKVRecord;
import org.apache.kafka.common.metadata.RemoveS3StreamRecord;
import org.apache.kafka.common.metadata.S3ObjectRecord;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.controller.stream.StreamClient;
import org.apache.kafka.controller.stream.TopicDeletion;
import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.metadata.bootstrap.BootstrapMetadata;
import org.apache.kafka.metadata.stream.S3Object;
import org.apache.kafka.metadata.stream.S3ObjectState;
import org.apache.kafka.metadata.stream.StreamTags;
import org.apache.kafka.metalog.LocalLogManager;
import org.apache.kafka.metalog.LocalLogManagerTestEnv;
import org.apache.kafka.raft.LeaderAndEpoch;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.server.common.automq.AutoMQVersion;
import org.apache.kafka.test.TestUtils;

import com.automq.stream.s3.Config;
import com.automq.stream.s3.objects.ObjectAttributes;
import com.automq.stream.s3.operator.MemoryObjectStorage;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.kafka.controller.ControllerRequestContextUtil.ANONYMOUS_CONTEXT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercises stream deletion through the Controller event queue and the replicated metadata log. */
@Timeout(60)
@Tag("S3Unit")
@SuppressWarnings("checkstyle:ClassDataAbstractionCoupling")
public class QuorumControllerStreamDeletionTest {
    private static final int BROKER_ID = 0;
    private static final long BROKER_EPOCH = 0L;
    private static final long STREAM_EPOCH = 0L;

    /** A single delete RPC must drain multiple atomic batches without changing the leader epoch. */
    @Test
    @Tag("S3Unit")
    public void testDeleteOversizedStream() throws Exception {
        try (LocalLogManagerTestEnv logEnv = new LocalLogManagerTestEnv.Builder(1).build();
             QuorumControllerTestEnv env = controllerEnv(logEnv, 10)) {
            QuorumController controller = env.activeController(true);
            int epoch = controller.curClaimEpoch();
            List<Long> objects = new ArrayList<>();
            long streamId = createAndCloseStreamWithObjects(controller, null, 16, objects);
            delete(controller, streamId);
            assertDrained(logEnv, streamId, objects);
            assertTrue(controller.isActive());
            assertEquals(epoch, controller.curClaimEpoch());
        }
    }

    /** A topic containing both an oversized stream and a small stream keeps its KV until both are removed. */
    @Test
    @Tag("S3Unit")
    public void testTopicCleanupWithOversizedStream() throws Exception {
        try (LocalLogManagerTestEnv logEnv = new LocalLogManagerTestEnv.Builder(1).build();
             QuorumControllerTestEnv env = controllerEnv(logEnv, 10)) {
            QuorumController controller = env.activeController(true);
            int epoch = controller.curClaimEpoch();
            Uuid topicId = new Uuid(1, 2);
            List<Long> largeObjects = new ArrayList<>();
            List<Long> smallObjects = new ArrayList<>();
            long largeStream = createAndCloseStreamWithObjects(controller, topicId, 16, largeObjects);
            long smallStream = createAndCloseStreamWithObjects(controller, topicId, 1, smallObjects);
            String key = TopicDeletion.TOPIC_DELETION_PREFIX + topicId;
            byte[] pending = Integer.toString(TopicDeletion.Status.PENDING.value()).getBytes(StandardCharsets.UTF_8);
            KVRecord deletion = new KVRecord().setKeyValues(List.of(
                new KVRecord.KeyValue().setKey(key).setValue(pending)));
            controller.appendWriteEvent("markTopicForDeletion", OptionalLong.empty(), () ->
                ControllerResult.atomicOf(List.of(new ApiMessageAndVersion(deletion, (short) 0)), null)).get();

            assertDrained(logEnv, largeStream, largeObjects);
            assertDrained(logEnv, smallStream, smallObjects);
            TestUtils.waitForCondition(() -> removedTopicKeys(logEnv).contains(key),
                20_000L, "Topic deletion key must be removed after all streams drain");
            MetadataImage image = replayCommittedImage(logEnv);
            assertNull(image.kv().getValue(null, key));
            assertEquals(epoch, controller.curClaimEpoch());
        }
    }

    private static List<String> removedTopicKeys(LocalLogManagerTestEnv logEnv) {
        return logEnv.allRecords().stream().map(ApiMessageAndVersion::message)
            .filter(RemoveKVRecord.class::isInstance).map(RemoveKVRecord.class::cast)
            .flatMap(record -> record.keys().stream()).filter(key -> key.startsWith(TopicDeletion.TOPIC_DELETION_PREFIX))
            .toList();
    }

    /** A different Controller must discover a committed marker and finish without another delete RPC. */
    @Test
    @Tag("S3Unit")
    public void testFailoverAfterMarker() throws Exception {
        AtomicReference<LocalLogManager.SharedLogData> log = new AtomicReference<>();
        try (LocalLogManagerTestEnv logEnv = new LocalLogManagerTestEnv.Builder(3)
                 .setSharedLogDataInitializer(log::set).build();
             QuorumControllerTestEnv env = controllerEnv(logEnv, 10)) {
            QuorumController leader = env.activeController(true);
            // Stop the first leader's timer so the handoff falls exactly after the marker commits.
            leader.streamControlManager().close();
            int epoch = leader.curClaimEpoch();
            List<Long> objects = new ArrayList<>();
            long streamId = createAndCloseStreamWithObjects(leader, null, 16, objects);
            delete(leader, streamId);
            var marked = replayCommittedImage(logEnv).streamsMetadata().getStreamMetadata(streamId);
            assertEquals(StreamTags.DeleteMark.VALUE, marked.tags().find(StreamTags.DeleteMark.KEY).value());
            assertEquals(objects.size(), marked.getStreamObjects().size());

            int successor = (leader.nodeId() + 1) % 3;
            log.get().append(OptionalLong.empty(), new LocalLogManager.LeaderChangeBatch(
                new LeaderAndEpoch(OptionalInt.of(successor), epoch + 1)));
            QuorumController newLeader = env.activeController(true);
            assertEquals(successor, newLeader.nodeId());
            assertDrained(logEnv, streamId, objects);
            assertEquals(epoch + 1, newLeader.curClaimEpoch());
        }
    }

    private static void delete(QuorumController controller, long streamId) throws Exception {
        DeleteStreamsResponseData response = controller.deleteStreams(ANONYMOUS_CONTEXT,
            new DeleteStreamsRequestData().setDeleteStreamRequests(List.of(
                new DeleteStreamRequest().setStreamId(streamId).setStreamEpoch(STREAM_EPOCH)))).get();
        assertEquals(Errors.NONE.code(), response.errorCode());
        assertEquals(1, response.deleteStreamResponses().size());
        assertEquals(Errors.NONE.code(), response.deleteStreamResponses().get(0).errorCode());
    }

    private static void assertDrained(LocalLogManagerTestEnv logEnv, long streamId, List<Long> objects)
        throws Exception {
        TestUtils.waitForCondition(() -> logEnv.allRecords().stream().anyMatch(record ->
            record.message() instanceof RemoveS3StreamRecord remove && remove.streamId() == streamId),
            20_000L, "Stream tombstone did not commit");
        MetadataImage image = replayCommittedImage(logEnv);
        assertNull(image.streamsMetadata().getStreamMetadata(streamId));
        for (long objectId : objects) {
            S3Object object = image.objectsMetadata().getObjectMetadata(objectId);
            assertNotNull(object);
            assertEquals(S3ObjectState.MARK_DESTROYED, object.getS3ObjectState());
            assertTrue(ObjectAttributes.from(object.getAttributes()).deepDelete(),
                () -> describeDeepDeleteFailure(logEnv, objectId, object));
        }
    }

    private static String describeDeepDeleteFailure(LocalLogManagerTestEnv logEnv, long objectId, S3Object object) {
        List<ApiMessageAndVersion> records = logEnv.allRecords();
        List<String> featureRecords = records.stream()
            .filter(r -> r.message() instanceof FeatureLevelRecord)
            .map(r -> "v" + r.version() + ":" + r.message())
            .toList();
        List<String> objectRecords = records.stream()
            .filter(r -> r.message() instanceof S3ObjectRecord obj && obj.objectId() == objectId)
            .map(r -> "v" + r.version() + ":" + r.message())
            .toList();
        return "Missing DEEP_DELETE for objectId=" + objectId
            + ", attrs=" + object.getAttributes()
            + ", features=" + featureRecords
            + ", objectRecords=" + objectRecords;
    }

    private static QuorumControllerTestEnv controllerEnv(LocalLogManagerTestEnv logEnv, int maxRecordsPerBatch)
        throws Exception {
        BootstrapMetadata bootstrap = BootstrapMetadata.fromRecords(List.of(
            new ApiMessageAndVersion(new FeatureLevelRecord()
                .setName(MetadataVersion.FEATURE_NAME)
                .setFeatureLevel(MetadataVersion.LATEST_PRODUCTION.featureLevel()), (short) 0),
            new ApiMessageAndVersion(new FeatureLevelRecord()
                .setName(AutoMQVersion.FEATURE_NAME)
                .setFeatureLevel(AutoMQVersion.LATEST.featureLevel()), (short) 0)), "Stream deletion batch test");
        return new QuorumControllerTestEnv.Builder(logEnv)
            .setBootstrapMetadata(bootstrap)
            .setControllerBuilderInitializer(builder -> builder
                .setMaxRecordsPerBatch(maxRecordsPerBatch)
                .setStreamClient(StreamClient.builder()
                    .streamConfig(new Config())
                    .objectStorage(new MemoryObjectStorage())
                    .build()))
            .build();
    }

    private static long createAndCloseStreamWithObjects(
        QuorumController controller,
        Uuid topicId,
        int objectCount,
        List<Long> outObjectIds
    ) throws Exception {
        controller.getOpeningStreams(ANONYMOUS_CONTEXT, new GetOpeningStreamsRequestData()
            .setNodeId(BROKER_ID).setNodeEpoch(BROKER_EPOCH)).get();
        CreateStreamRequest createReq = new CreateStreamRequest().setNodeId(BROKER_ID);
        if (topicId != null) {
            createReq.tags().add(new CreateStreamsRequestData.Tag().setKey(StreamTags.Topic.KEY)
                .setValue(StreamTags.Topic.encode(topicId)));
        }
        CreateStreamsResponseData createResp = controller.createStreams(ANONYMOUS_CONTEXT,
            new CreateStreamsRequestData()
                .setNodeId(BROKER_ID)
                .setNodeEpoch(BROKER_EPOCH)
                .setCreateStreamRequests(List.of(createReq))).get();
        long streamId = createResp.createStreamResponses().get(0).streamId();

        controller.openStreams(ANONYMOUS_CONTEXT, new OpenStreamsRequestData()
            .setNodeId(BROKER_ID)
            .setNodeEpoch(BROKER_EPOCH)
            .setOpenStreamRequests(List.of(new OpenStreamRequest()
                .setStreamId(streamId)
                .setStreamEpoch(STREAM_EPOCH)))).get();

        for (int i = 0; i < objectCount; i++) {
            PrepareS3ObjectResponseData prep = controller.prepareObject(ANONYMOUS_CONTEXT,
                new PrepareS3ObjectRequestData()
                    .setNodeId(BROKER_ID)
                    .setPreparedCount(1)
                    .setTimeToLiveInMs(TimeUnit.MINUTES.toMillis(10))).get();
            assertEquals(Errors.NONE.code(), prep.errorCode());
            long objectId = prep.firstS3ObjectId();
            outObjectIds.add(objectId);
            CommitStreamObjectResponseData commit = controller.commitStreamObject(ANONYMOUS_CONTEXT,
                new CommitStreamObjectRequestData()
                    .setNodeId(BROKER_ID)
                    .setNodeEpoch(BROKER_EPOCH)
                    .setObjectId(objectId)
                    .setStreamId(streamId)
                    .setStreamEpoch(STREAM_EPOCH)
                    .setStartOffset(i * 10L)
                    .setEndOffset((i + 1) * 10L)
                    .setObjectSize(1024L)).get();
            assertEquals(Errors.NONE.code(), commit.errorCode());
        }

        controller.closeStreams(ANONYMOUS_CONTEXT, new CloseStreamsRequestData()
            .setNodeId(BROKER_ID)
            .setNodeEpoch(BROKER_EPOCH)
            .setCloseStreamRequests(List.of(new CloseStreamRequest()
                .setStreamId(streamId)
                .setStreamEpoch(STREAM_EPOCH)))).get();
        return streamId;
    }

    private static MetadataImage replayCommittedImage(LocalLogManagerTestEnv logEnv) {
        MetadataDelta delta = new MetadataDelta(MetadataImage.EMPTY);
        for (ApiMessageAndVersion record : logEnv.allRecords()) {
            if (record.message() instanceof BeginTransactionRecord
                || record.message() instanceof EndTransactionRecord
                || record.message() instanceof AbortTransactionRecord
                || record.message() instanceof NoOpRecord) {
                continue;
            }
            delta.replay(record.message());
        }
        return delta.apply(MetadataImage.EMPTY.provenance());
    }
}
