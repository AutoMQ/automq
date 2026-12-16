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

package kafka.automq.table.events;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("S3Unit")
public class EventTest {

    @Test
    public void testCommitRequestCodec() throws IOException {
        Event event = new Event(1, EventType.COMMIT_REQUEST,
            new CommitRequest(UUID.randomUUID(), "topic-xx", List.of(new WorkerOffset(1, 2, 3)))
        );
        Event rst = AvroCodec.decode(AvroCodec.encode(event));

        assertEquals(event.timestamp(), rst.timestamp());
        assertEquals(event.type(), rst.type());
        CommitRequest req1 = event.payload();
        CommitRequest req2 = rst.payload();
        assertEquals(req1.commitId(), req2.commitId());
        assertEquals(req1.topic(), req2.topic());
        assertEquals(req1.offsets().size(), req2.offsets().size());
        assertTrue(workOffsetEqual(req1.offsets().get(0), req2.offsets().get(0)));
    }

    @Test
    public void testCommitResponseCodec() throws IOException {
        Event event = new Event(2, EventType.COMMIT_RESPONSE,
            new CommitResponse(
                Types.StructType.of(),
                233,
                UUID.randomUUID(),
                "topic",
                List.of(new WorkerOffset(1, 2, 3)),
                List.of(EventTestUtil.createDataFile()), List.of(EventTestUtil.createDeleteFile(),
                EventTestUtil.createDeleteFile()),
                new TopicMetric(233),
                List.of(new PartitionMetric(1, 200))
            )
        );
        Event rst = AvroCodec.decode(AvroCodec.encode(event));
        assertEquals(event.timestamp(), rst.timestamp());
        assertEquals(event.type(), rst.type());
        CommitResponse resp1 = event.payload();
        CommitResponse resp2 = rst.payload();
        assertEquals(resp1.code(), resp2.code());
        assertEquals(resp1.commitId(), resp2.commitId());
        assertEquals(resp1.topic(), resp2.topic());
        assertEquals(resp1.nextOffsets().size(), resp2.nextOffsets().size());
        assertTrue(workOffsetEqual(resp1.nextOffsets().get(0), resp2.nextOffsets().get(0)));

        assertEquals(1, resp2.dataFiles().size());
        assertEquals(resp1.dataFiles().get(0).path(), resp2.dataFiles().get(0).path());

        assertEquals(2, resp2.deleteFiles().size());
        assertEquals(resp1.deleteFiles().get(0).path(), resp2.deleteFiles().get(0).path());
        assertEquals(resp1.deleteFiles().get(1).path(), resp2.deleteFiles().get(1).path());

        assertEquals(resp1.topicMetric(), resp2.topicMetric());
        assertEquals(resp1.partitionMetrics(), resp2.partitionMetrics());
    }

    /** Schema probes round-trip the source offsets and Iceberg identifier fields. */
    @Test
    void schemaProbeCodec() throws IOException {
        var schema = new org.apache.iceberg.Schema(List.of(Types.NestedField.required(1, "id", Types.LongType.get())), Set.of(1));
        var source = new WorkerOffset(1, 2, 3);
        CommitRequest request = new CommitRequest(UUID.randomUUID(), "topic", CommitRequest.NOOP_SPEC_ID, List.of(source), true);
        CommitRequest decoded = AvroCodec.<Event>decode(
            AvroCodec.encode(new Event(1, EventType.COMMIT_REQUEST, request))).payload();
        assertTrue(decoded.schemaOnly());
        assertEquals(List.of(source), decoded.offsets());

        CommitResponse response = CommitResponse.schemaProbe(request, Errors.NONE, List.of(source), SchemaParser.toJson(schema));
        CommitResponse proposal = AvroCodec.<Event>decode(
            AvroCodec.encode(new Event(2, EventType.COMMIT_RESPONSE, response))).payload();
        assertEquals(request.commitId(), proposal.commitId());
        assertEquals(List.of(source), proposal.nextOffsets());
        assertEquals(Set.of("id"), SchemaParser.fromJson(proposal.proposedSchema()).identifierFieldNames());
    }

    /** Persisted messages from before schema probing decode with ordinary commit semantics. */
    @Test
    void readsLegacyMessagesWithoutSchemaFields() throws IOException {
        CommitRequest request = new CommitRequest(UUID.randomUUID(), "topic", List.of(new WorkerOffset(1, 2, 3)));
        CommitRequest decodedRequest = AvroCodec.decode(AvroCodec.encode(legacyRecord(request, "schemaOnly")));
        assertFalse(decodedRequest.schemaOnly());
        assertEquals(request.offsets(), decodedRequest.offsets());

        CommitResponse response = CommitResponse.schemaProbe(request, Errors.NONE, request.offsets(), null);
        CommitResponse decodedResponse = AvroCodec.decode(AvroCodec.encode(legacyRecord(response, "proposedSchema")));
        assertNull(decodedResponse.proposedSchema());
        assertEquals(response.nextOffsets(), decodedResponse.nextOffsets());
    }

    private static GenericData.Record legacyRecord(Payload payload, String omit) {
        Schema schema = payload.getSchema();
        List<Schema.Field> fields = schema.getFields().stream().filter(field -> !field.name().equals(omit))
            .map(field -> new Schema.Field(field, field.schema())).toList();
        Schema legacy = Schema.createRecord(schema.getName(), schema.getDoc(), schema.getNamespace(), false, fields);
        GenericData.Record record = new GenericData.Record(legacy);
        for (Schema.Field field : fields) {
            record.put(field.name(), payload.get(schema.getField(field.name()).pos()));
        }
        return record;
    }

    private boolean workOffsetEqual(WorkerOffset o1, WorkerOffset o2) {
        return o1.partition() == o2.partition() && o1.epoch() == o2.epoch() && o1.offset() == o2.offset();
    }

}
