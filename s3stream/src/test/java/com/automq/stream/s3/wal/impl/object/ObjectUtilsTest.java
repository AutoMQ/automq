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

import com.automq.stream.s3.operator.ObjectStorage;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static com.automq.stream.s3.wal.impl.object.ObjectUtils.DATA_FILE_ALIGN_SIZE;
import static com.automq.stream.s3.wal.impl.object.ObjectUtils.genShardedObjectPathV1;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** Protects WAL object layout compatibility and epoch precedence during recovery. */
@Tag("S3Unit")
public class ObjectUtilsTest {
    /** Shards rotate at 64 MiB boundaries, wrap after all 256 prefixes, and precede the epoch. */
    @Test
    public void testShardPaths() {
        String prefix = ObjectUtils.nodePrefix("clusterA", 1001, "rc");
        assertEquals(prefix + "s00/42/wal/0-67108864", genShardedObjectPathV1(prefix, 42, 0, DATA_FILE_ALIGN_SIZE));
        assertEquals(prefix + "s01/42/wal/67108864-134217728",
            genShardedObjectPathV1(prefix, 42, DATA_FILE_ALIGN_SIZE, 2 * DATA_FILE_ALIGN_SIZE));
        assertShard(prefix, 63, "s3f");
        assertShard(prefix, 64, "s40");
        assertShard(prefix, 255, "sff");
        assertShard(prefix, 256, "s00");
        assertShard(prefix, 257, "s01");
        assertShard(prefix, 511, "sff");
    }

    /** Listing may mix v0, legacy v1, and sharded v1 objects; parsing preserves exact paths and ordering. */
    @Test
    public void testMixedLayoutParsing() {
        String prefix = ObjectUtils.nodePrefix("clusterA", 1001);
        String v0 = prefix + "40/wal/0";
        String legacy = prefix + "41/wal/67108864-134217728";
        String sharded = prefix + "s02/42/wal/134217728-201326592";
        List<WALObject> objects = ObjectUtils.parse(List.of(
            new ObjectStorage.ObjectInfo((short) 7, sharded, 0, 100),
            new ObjectStorage.ObjectInfo((short) 7, v0, 0, 100),
            new ObjectStorage.ObjectInfo((short) 7, legacy, 0, 100)));
        assertEquals(List.of(v0, legacy, sharded), objects.stream().map(WALObject::path).toList());
        assertEquals(List.of(40L, 41L, 42L), objects.stream().map(WALObject::epoch).toList());
        assertEquals(2 * DATA_FILE_ALIGN_SIZE, objects.get(2).startOffset());
        assertEquals(3 * DATA_FILE_ALIGN_SIZE, objects.get(2).endOffset());
        assertEquals(7, objects.get(2).bucketId());
    }

    /** Given epoch-ordered objects, each takeover removes all superseded old tails and preserves the valid prefix. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("overlapCases")
    public void testSkipOverlapObjects(String scenario, List<WALObject> objects,
        List<WALObject> expectedOverlaps, List<WALObject> expectedRetained) {
        List<WALObject> result = new ArrayList<>(objects);
        List<WALObject> overlaps = ObjectUtils.skipOverlapObjects(result);

        assertEquals(expectedRetained, result, scenario);
        assertEquals(expectedOverlaps.size(), overlaps.size(), scenario);
        assertEquals(Set.copyOf(expectedOverlaps), Set.copyOf(overlaps), scenario);
    }

    private static Stream<Arguments> overlapCases() {
        WALObject oldPrefix = walObject(1, 0, 10);
        WALObject oldTail1 = walObject(1, 10, 20);
        WALObject oldTail2 = walObject(1, 20, 30);
        WALObject newPrefix = walObject(2, 10, 20);
        WALObject newTail1 = walObject(2, 20, 30);
        WALObject newTail2 = walObject(2, 30, 40);
        WALObject latest = walObject(3, 20, 30);
        WALObject earlierLatest = walObject(3, 10, 20);
        WALObject replacement = walObject(2, 0, 10);
        List<WALObject> sameEpoch = List.of(oldPrefix, oldTail1, oldTail2);
        List<WALObject> sameEpochOverlap = List.of(walObject(1, 0, 20), walObject(1, 10, 30));
        List<WALObject> adjacentEpochs = List.of(oldPrefix, newPrefix, latest);
        List<WALObject> discontinuousEpochs = List.of(oldPrefix, newTail1);

        return Stream.of(
            Arguments.of("empty", List.of(), List.of(), List.of()),
            Arguments.of("single object", List.of(oldPrefix), List.of(), List.of(oldPrefix)),
            Arguments.of("same epoch", sameEpoch, List.of(), sameEpoch),
            Arguments.of("same epoch overlap is preserved", sameEpochOverlap, List.of(), sameEpochOverlap),
            Arguments.of("adjacent epochs", adjacentEpochs, List.of(), adjacentEpochs),
            Arguments.of("discontinuous epochs", discontinuousEpochs, List.of(), discontinuousEpochs),
            Arguments.of("single overlapping tail",
                List.of(oldPrefix, oldTail1, newPrefix),
                List.of(oldTail1), List.of(oldPrefix, newPrefix)),
            Arguments.of("multiple overlapping tails",
                List.of(oldPrefix, oldTail1, oldTail2, newPrefix, newTail1, newTail2),
                List.of(oldTail1, oldTail2), List.of(oldPrefix, newPrefix, newTail1, newTail2)),
            Arguments.of("takeover replaces all old objects",
                List.of(oldPrefix, oldTail1, replacement),
                List.of(oldPrefix, oldTail1), List.of(replacement)),
            Arguments.of("repeated takeovers preserve the valid prefix",
                List.of(oldPrefix, oldTail1, oldTail2, newPrefix, newTail1, newTail2, latest),
                List.of(oldTail1, oldTail2, newTail1, newTail2), List.of(oldPrefix, newPrefix, latest)),
            Arguments.of("takeover supersedes multiple earlier epochs",
                List.of(oldPrefix, oldTail1, newTail1, earlierLatest),
                List.of(oldTail1, newTail1), List.of(oldPrefix, earlierLatest))
        );
    }

    private static WALObject walObject(long epoch, long startOffset, long endOffset) {
        String path = epoch + "/wal/" + startOffset + "-" + endOffset;
        return new WALObject((short) 0, path, epoch, startOffset, endOffset, endOffset - startOffset);
    }

    private static void assertShard(String prefix, long objectIndex, String shard) {
        long start = objectIndex * DATA_FILE_ALIGN_SIZE;
        long end = start + DATA_FILE_ALIGN_SIZE;
        assertEquals(prefix + shard + "/42/wal/" + start + "-" + end,
            genShardedObjectPathV1(prefix, 42, start, end));
    }
}
