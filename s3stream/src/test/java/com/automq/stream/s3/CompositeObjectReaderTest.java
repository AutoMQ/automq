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

import com.automq.stream.s3.CompositeObjectReader.BasicObjectInfoExt;
import com.automq.stream.s3.ObjectReader.ObjectParseException;
import com.automq.stream.s3.metadata.S3ObjectMetadata;
import com.automq.stream.s3.metadata.S3ObjectType;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Verifies ownership of the range-read buffer across composite object parsing and reader close. */
@Tag("S3Unit")
class CompositeObjectReaderTest {
    private static final int INDEX_POSITION = CompositeObject.OBJECT_BLOCK_HEADER_SIZE + CompositeObject.OBJECT_UNIT_SIZE;
    private static final int FOOTER_POSITION = INDEX_POSITION + DataBlockIndex.BLOCK_INDEX_SIZE;
    private final ByteBuf buf = PooledByteBufAllocator.DEFAULT.directBuffer(FOOTER_POSITION + CompositeObject.FOOTER_SIZE);

    @BeforeEach
    void writeCompositeObject() {
        buf.writeByte(CompositeObject.OBJECTS_BLOCK_MAGIC).writeInt(1);
        buf.writeLong(42).writeInt(0).writeShort(0);
        new DataBlockIndex(7, 0, 1, 1, 0, 64).encode(buf);
        buf.writeLong(INDEX_POSITION).writeInt(DataBlockIndex.BLOCK_INDEX_SIZE);
        buf.writeZero(CompositeObject.FOOTER_SIZE - 2 * Long.BYTES - Integer.BYTES);
        buf.writeLong(CompositeObject.FOOTER_MAGIC);
    }

    @AfterEach
    void assertBufferReleased() {
        try {
            assertEquals(0, buf.refCnt());
        } finally {
            if (buf.refCnt() > 0) {
                buf.release(buf.refCnt());
            }
        }
    }

    /** Both blocks must remain readable until the reader releases their two references on close. */
    @Test
    void testReadAndClose() {
        try (CompositeObjectReader reader = reader(CompletableFuture.completedFuture(buf))) {
            BasicObjectInfoExt info = (BasicObjectInfoExt) reader.basicObjectInfo().join();
            assertEquals(42, info.objectsBlock().get(0).objectId());
            assertEquals(7, info.indexBlock().get(0).streamId());
            assertEquals(2, buf.refCnt());
        }
    }

    /** Closing while the range read is pending must release both blocks as soon as parsing succeeds. */
    @Test
    void testCloseBeforeReadCompletes() {
        CompletableFuture<ByteBuf> read = new CompletableFuture<>();
        CompletableFuture<ObjectReader.BasicObjectInfo> info;
        try (CompositeObjectReader reader = reader(read)) {
            info = reader.basicObjectInfo();
        }
        read.complete(buf);
        info.join();
    }

    /** A short footer with valid trailing magic must preserve the bounds failure. */
    @Test
    void testTruncatedFooter() {
        buf.readerIndex(FOOTER_POSITION + 1);
        assertParseFailure(IndexOutOfBoundsException.class);
    }

    /** Bad footer magic must release the input before either block is parsed. */
    @Test
    void testInvalidFooterMagic() {
        buf.setLong(buf.writerIndex() - Long.BYTES, 0);
        assertParseFailure(ObjectParseException.class);
    }

    /** An invalid index position must fail when slicing the objects block. */
    @Test
    void testInvalidIndexPosition() {
        buf.setLong(FOOTER_POSITION, buf.readableBytes() + 1);
        assertParseFailure(IndexOutOfBoundsException.class);
    }

    /** An oversized index must not leak the already sliced objects block. */
    @Test
    void testInvalidIndexLength() {
        buf.setInt(FOOTER_POSITION + Long.BYTES, buf.readableBytes());
        assertParseFailure(IndexOutOfBoundsException.class);
    }

    /** Bad objects block magic must preserve the parse error and release both slices. */
    @Test
    void testInvalidObjectsMagic() {
        buf.setByte(0, 0);
        assertParseFailure(ObjectParseException.class);
    }

    private void assertParseFailure(Class<? extends Throwable> expected) {
        try (CompositeObjectReader reader = reader(CompletableFuture.completedFuture(buf))) {
            CompletionException ex = assertThrows(CompletionException.class, () -> reader.basicObjectInfo().join());
            assertInstanceOf(expected, ex.getCause());
        }
    }

    private CompositeObjectReader reader(CompletableFuture<ByteBuf> read) {
        S3ObjectMetadata metadata = new S3ObjectMetadata(3, buf.readableBytes(), S3ObjectType.COMPOSITE);
        return CompositeObject.reader(metadata, (options, object, start, end) -> read);
    }
}
