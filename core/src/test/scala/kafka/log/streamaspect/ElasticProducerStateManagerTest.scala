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

package kafka.log.streamaspect

import kafka.utils.TestUtils
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.{DuplicateSequenceException, InvalidProducerEpochException, InvalidTxnStateException, OutOfOrderSequenceException, TransactionCoordinatorFencedException}
import org.apache.kafka.common.internals.Topic
import org.apache.kafka.common.record.{ControlRecordType, EndTransactionMarker, Record, RecordBatch}
import org.apache.kafka.common.utils.{MockTime, Utils}
import org.apache.kafka.coordinator.transaction.TransactionLogConfigs
import org.apache.kafka.storage.internals.log._
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.{AfterEach, BeforeEach, Tag, Test, Timeout}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.Mockito.{mock, when}
import kafka.log.streamaspect.ElasticProducerStateManager.AWAIT_SEQ_ZERO_TIMEOUT

import java.io.File
import java.nio.ByteBuffer
import java.util
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{CompletableFuture, ConcurrentSkipListMap}
import java.util.{Collections, Optional, OptionalLong}
import scala.compat.java8.OptionConverters.RichOptionalGeneric
import scala.jdk.CollectionConverters._

@Timeout(60)
@Tag("S3Unit")
class ElasticProducerStateManagerTest {

    private var logDir: File = _
    private var stateManager: ProducerStateManager = _
    private val partition = new TopicPartition("test", 0)
    private val producerId = 1L
    private val maxTransactionTimeoutMs = 5 * 60 * 1000
    private val producerStateManagerConfig = new ProducerStateManagerConfig(TransactionLogConfigs.PRODUCER_ID_EXPIRATION_MS_DEFAULT, true)
    private val lateTransactionTimeoutMs = maxTransactionTimeoutMs + ProducerStateManager.LATE_TRANSACTION_BUFFER_MS
    private val time = new MockTime

    private var snapshotsMap: util.NavigableMap[java.lang.Long, ByteBuffer] = _

    @BeforeEach
    def setUp(): Unit = {
        logDir = TestUtils.tempDir()
        snapshotsMap = new ConcurrentSkipListMap[java.lang.Long, ByteBuffer]()
        stateManager = new ElasticProducerStateManager(partition, logDir, maxTransactionTimeoutMs,
            producerStateManagerConfig, time, snapshotsMap, _ => CompletableFuture.completedFuture(null))
    }

    @AfterEach
    def tearDown(): Unit = {
        Utils.delete(logDir)
    }

    @Test
    def testBasicIdMapping(): Unit = {
        val epoch = 0.toShort

        // First entry for id 0 added
        append(stateManager, producerId, epoch, 0, 0L, 0L)

        // Second entry for id 0 added
        append(stateManager, producerId, epoch, 1, 0L, 1L)

        // Duplicates are checked separately and should result in OutOfOrderSequence if appended
        assertThrows(classOf[OutOfOrderSequenceException], () => append(stateManager, producerId, epoch, 1, 0L, 1L))

        // Invalid sequence number (greater than next expected sequence number)
        assertThrows(classOf[OutOfOrderSequenceException], () => append(stateManager, producerId, epoch, 5, 0L, 2L))

        // Change epoch
        append(stateManager, producerId, (epoch + 1).toShort, 0, 0L, 3L)

        // Incorrect epoch
        assertThrows(classOf[InvalidProducerEpochException], () => append(stateManager, producerId, epoch, 0, 0L, 4L))
    }

    @Test
    def testRoutedStateWaitsForReplicationAndEnforcesNextSequence(): Unit = {
        val manager = stateManager.asInstanceOf[ElasticProducerStateManager]
        manager.recordRoutedBatch(new ElasticProducerStateManager.RoutedBatch(producerId, 3.toShort, 0, 3, 10L, 13L, time.milliseconds()))
        manager.applyRoutedBatches(13L)
        assertFalse(manager.lastEntry(producerId).isPresent)
        manager.applyRoutedBatches(14L)
        assertEquals(3, manager.lastEntry(producerId).get.lastSeq)
        assertFalse(manager.lastEntry(producerId).get.currentTxnFirstOffset.isPresent)
        assertThrows(classOf[OutOfOrderSequenceException], () => append(manager, producerId, 3.toShort, 5, 14L))
        append(manager, producerId, 3.toShort, 4, 14L)
        append(manager, producerId, 3.toShort, 5, 15L)
        assertEquals(5, manager.lastEntry(producerId).get.lastSeq)
    }

    @Test
    def testRoutedSnapshotPersistsWithoutAdvancingLogOffset(): Unit = {
        val manager = stateManager.asInstanceOf[ElasticProducerStateManager]
        manager.updateMapEndOffset(14L)
        manager.takeSnapshot()
        manager.recordRoutedBatch(new ElasticProducerStateManager.RoutedBatch(producerId, 3.toShort, 0, 3, 10L, 13L, time.milliseconds()))
        manager.applyRoutedBatches(14L)
        manager.persistRoutedState().join()
        val recovered = new ElasticProducerStateManager(partition, logDir, maxTransactionTimeoutMs,
            producerStateManagerConfig, time, snapshotsMap, _ => CompletableFuture.completedFuture(null))
        recovered.truncateAndReload(0L, 14L, time.milliseconds())
        assertEquals(3, recovered.lastEntry(producerId).get.lastSeq)
        append(recovered, producerId, 3.toShort, 4, 14L)
    }

    @Test
    def testRoutedSequenceGapAfterSnapshotRecovery(): Unit = {
        val manager = stateManager.asInstanceOf[ElasticProducerStateManager]
        val epoch = 3.toShort
        manager.recordRoutedBatch(new ElasticProducerStateManager.RoutedBatch(producerId, epoch, 997, 1000, 10L, 13L, time.milliseconds()))
        manager.applyRoutedBatches(14L)
        manager.updateMapEndOffset(14L)
        manager.persistRoutedState().join()
        val recovered = new ElasticProducerStateManager(partition, logDir, maxTransactionTimeoutMs,
            producerStateManagerConfig, time, snapshotsMap, _ => CompletableFuture.completedFuture(null))
        recovered.truncateAndReload(0L, 14L, time.milliseconds())
        assertEquals(1000, recovered.lastEntry(producerId).get.lastSeq)

        recovered.recordRoutedBatch(new ElasticProducerStateManager.RoutedBatch(producerId, epoch, 1004, 1007, 17L, 20L, time.milliseconds()))
        recovered.applyRoutedBatches(20L)
        assertEquals(1000, recovered.lastEntry(producerId).get.lastSeq)
        assertTrue(recovered.persistRoutedState().isCompletedExceptionally)
        recovered.applyRoutedBatches(21L)
        assertEquals(1007, recovered.lastEntry(producerId).get.lastSeq)
        assertFalse(recovered.lastEntry(producerId).get.currentTxnFirstOffset.isPresent)

        recovered.recordRoutedBatch(new ElasticProducerStateManager.RoutedBatch(producerId, epoch, 1001, 1003, 21L, 23L, time.milliseconds()))
        recovered.recordRoutedBatch(new ElasticProducerStateManager.RoutedBatch(producerId, epoch, 1007, 1008, 24L, 25L, time.milliseconds()))
        val otherProducerId = producerId + 1
        recovered.recordRoutedBatch(new ElasticProducerStateManager.RoutedBatch(otherProducerId, epoch, 0, 0, 26L, 26L, time.milliseconds()))
        recovered.applyRoutedBatches(27L)
        assertEquals(1007, recovered.lastEntry(producerId).get.lastSeq)
        assertEquals(20L, recovered.lastEntry(producerId).get.lastDataOffset)
        assertEquals(0, recovered.lastEntry(otherProducerId).get.lastSeq)
        assertThrows(classOf[OutOfOrderSequenceException], () => append(recovered, producerId, epoch, 1009, 27L))
        append(recovered, producerId, epoch, 1008, 27L)
        assertEquals(1008, recovered.lastEntry(producerId).get.lastSeq)
    }

    @Test
    def testRecoveredRoutedStateDoesNotInferDuplicatesAcrossSequenceGap(): Unit = {
        val manager = stateManager.asInstanceOf[ElasticProducerStateManager]
        val epoch = 3.toShort
        manager.recordRoutedBatch(new ElasticProducerStateManager.RoutedBatch(producerId, epoch, 997, 1000, 10L, 13L, time.milliseconds()))
        manager.recordRoutedBatch(new ElasticProducerStateManager.RoutedBatch(producerId, epoch, 1004, 1007, 17L, 20L, time.milliseconds()))
        manager.applyRoutedBatches(21L)
        manager.updateMapEndOffset(21L)
        manager.persistRoutedState().join()

        val recovered = new ElasticProducerStateManager(partition, logDir, maxTransactionTimeoutMs,
            producerStateManagerConfig, time, snapshotsMap, _ => CompletableFuture.completedFuture(null))
        recovered.truncateAndReload(0L, 21L, time.milliseconds())
        val entry = recovered.lastEntry(producerId).get

        val missingBatch = mock(classOf[RecordBatch])
        when(missingBatch.producerEpoch()).thenReturn(epoch)
        when(missingBatch.baseSequence()).thenReturn(1001)
        when(missingBatch.lastSequence()).thenReturn(1003)
        assertThrows(classOf[DuplicateSequenceException], () => entry.findDuplicateBatch(missingBatch))
        assertTrue(entry.findDuplicateBatch(missingBatch, false).isEmpty)
        assertThrows(classOf[OutOfOrderSequenceException], () => append(recovered, producerId, epoch, 1001, 21L))

        val duplicateBatch = mock(classOf[RecordBatch])
        when(duplicateBatch.producerEpoch()).thenReturn(epoch)
        when(duplicateBatch.baseSequence()).thenReturn(1004)
        when(duplicateBatch.lastSequence()).thenReturn(1007)
        assertEquals(20L, entry.findDuplicateBatch(duplicateBatch, false).get.lastOffset)
    }

    @Test
    def testRoutedSequenceWraparoundAndEpochChange(): Unit = {
        val manager = stateManager.asInstanceOf[ElasticProducerStateManager]
        val epoch = 3.toShort
        val maxSequence = Int.MaxValue
        manager.recordRoutedBatch(new ElasticProducerStateManager.RoutedBatch(producerId, epoch, maxSequence - 2, maxSequence - 2,
            10L, 10L, time.milliseconds()))
        manager.recordRoutedBatch(new ElasticProducerStateManager.RoutedBatch(producerId, epoch, maxSequence, 1, 11L, 13L, time.milliseconds()))
        manager.applyRoutedBatches(14L)
        assertEquals(1, manager.lastEntry(producerId).get.lastSeq)

        val ambiguousSequence = (1 << 30) + 1
        manager.recordRoutedBatch(new ElasticProducerStateManager.RoutedBatch(producerId, epoch, maxSequence - 1, maxSequence - 1,
            14L, 14L, time.milliseconds()))
        manager.recordRoutedBatch(new ElasticProducerStateManager.RoutedBatch(producerId, epoch, ambiguousSequence, ambiguousSequence,
            15L, 15L, time.milliseconds()))
        manager.applyRoutedBatches(16L)
        assertEquals(1, manager.lastEntry(producerId).get.lastSeq)

        val nextEpoch = (epoch + 1).toShort
        manager.recordRoutedBatch(new ElasticProducerStateManager.RoutedBatch(producerId, nextEpoch, 0, 0, 16L, 16L, time.milliseconds()))
        manager.recordRoutedBatch(new ElasticProducerStateManager.RoutedBatch(producerId, epoch, 2, 2, 17L, 17L, time.milliseconds()))
        manager.applyRoutedBatches(18L)
        assertEquals(nextEpoch, manager.lastEntry(producerId).get.producerEpoch)
        assertEquals(0, manager.lastEntry(producerId).get.lastSeq)
    }

    @Test
    def testAppendTxnMarkerWithNoProducerState(): Unit = {
        val producerEpoch = 2.toShort
        appendEndTxnMarker(stateManager, producerId, producerEpoch, ControlRecordType.COMMIT, offset = 27L)

        val firstEntry = stateManager.lastEntry(producerId).orElseThrow(() => new RuntimeException("Expected last entry to be defined"))
        assertEquals(producerEpoch, firstEntry.producerEpoch)
        assertEquals(producerId, firstEntry.producerId)
        assertEquals(RecordBatch.NO_SEQUENCE, firstEntry.lastSeq)

        // Fencing should continue to work even if the marker is the only thing left
        assertThrows(classOf[InvalidProducerEpochException], () => append(stateManager, producerId, 0.toShort, 0, 0L, 4L))

        // If the transaction marker is the only thing left in the log, then an attempt to write using a
        // non-zero sequence number should cause an OutOfOrderSequenceException, so that the producer can reset its state
        assertThrows(classOf[OutOfOrderSequenceException], () => append(stateManager, producerId, producerEpoch, 17, 0L, 4L))

        // The broker should accept the request if the sequence number is reset to 0
        append(stateManager, producerId, producerEpoch, 0, 39L, 4L)
        val secondEntry = stateManager.lastEntry(producerId).orElseThrow(() => new RuntimeException("Expected last entry to be defined"))
        assertEquals(producerEpoch, secondEntry.producerEpoch)
        assertEquals(producerId, secondEntry.producerId)
        assertEquals(0, secondEntry.lastSeq)
    }

    @Test
    def testPromoteBootstrapAcceptsFirstNonZeroSequenceOnce(): Unit = {
        val epoch = 0.toShort
        assertThrows(classOf[OutOfOrderSequenceException], () => append(stateManager, producerId, epoch, 4, 0L))

        stateManager.asInstanceOf[ElasticProducerStateManager].registerRoutedProducer(producerId, epoch)
        stateManager.asInstanceOf[ElasticProducerStateManager].enablePromoteBootstrap()
        append(stateManager, producerId, epoch, 4, 1L)
        assertEquals(4, stateManager.lastEntry(producerId).get.lastSeq)

        assertThrows(classOf[OutOfOrderSequenceException], () => append(stateManager, producerId, epoch, 9, 2L))
        stateManager.asInstanceOf[ElasticProducerStateManager].disablePromoteBootstrap()
    }

    @Test
    def testPromoteBootstrapMarkerAndMultipleProducers(): Unit = {
        val manager = stateManager.asInstanceOf[ElasticProducerStateManager]
        val epoch = 0.toShort
        manager.registerRoutedProducer(producerId, epoch)
        manager.registerRoutedProducer(producerId + 1, epoch)
        manager.enablePromoteBootstrap()
        assertTrue(manager.shouldSkipPromoteMarker(producerId, epoch))
        assertFalse(manager.shouldSkipPromoteMarker(producerId + 2, epoch))
        assertFalse(manager.shouldSkipPromoteMarker(producerId, 1.toShort))
        append(stateManager, producerId, epoch, 4, 0L)
        assertFalse(manager.shouldSkipPromoteMarker(producerId, epoch))
        append(stateManager, producerId + 1, epoch, 7, 1L)
        assertEquals(7, stateManager.lastEntry(producerId + 1).get.lastSeq)
        assertThrows(classOf[OutOfOrderSequenceException], () => append(stateManager, producerId + 2, epoch, 4, 2L))
    }

    @Test
    def testPromoteBootstrapExpiresAndPreservesEpochFencing(): Unit = {
        val manager = stateManager.asInstanceOf[ElasticProducerStateManager]
        val epoch = 1.toShort
        manager.registerRoutedProducer(producerId, epoch)
        manager.enablePromoteBootstrap()
        append(stateManager, producerId, epoch, 4, 0L)
        assertThrows(classOf[InvalidProducerEpochException], () => append(stateManager, producerId, 0.toShort, 5, 1L))
        manager.registerRoutedProducer(producerId + 1, epoch)
        time.sleep(60000)
        assertFalse(manager.isPromoteBootstrapEnabled())
        assertFalse(manager.shouldSkipPromoteMarker(producerId + 1, epoch))
        assertThrows(classOf[OutOfOrderSequenceException], () => append(stateManager, producerId + 1, epoch, 4, 1L))
    }

    @Test
    def testProducerSequenceWrapAround(): Unit = {
        val epoch = 15.toShort
        val sequence = Int.MaxValue
        val offset = 735L
        append(stateManager, producerId, epoch, sequence, offset, origin = AppendOrigin.REPLICATION)

        append(stateManager, producerId, epoch, 0, offset + 500)

        val maybeLastEntry = stateManager.lastEntry(producerId)
        assertTrue(maybeLastEntry.isPresent)

        val lastEntry = maybeLastEntry.get
        assertEquals(epoch, lastEntry.producerEpoch)

        assertEquals(Int.MaxValue, lastEntry.firstSeq)
        assertEquals(0, lastEntry.lastSeq)
    }

    @Test
    def testProducerSequenceWithWrapAroundBatchRecord(): Unit = {
        val epoch = 15.toShort

        val appendInfo = stateManager.prepareUpdate(producerId, AppendOrigin.REPLICATION)
        // Sequence number wrap around
        appendInfo.appendDataBatch(epoch, Int.MaxValue - 10, 9, time.milliseconds(),
            new LogOffsetMetadata(2000L), 2020L, false)
        assertEquals(Optional.empty(), stateManager.lastEntry(producerId))
        stateManager.update(appendInfo)
        assertTrue(stateManager.lastEntry(producerId).isPresent)

        val lastEntry = stateManager.lastEntry(producerId).get
        assertEquals(Int.MaxValue-10, lastEntry.firstSeq)
        assertEquals(9, lastEntry.lastSeq)
        assertEquals(2000L, lastEntry.firstDataOffset)
        assertEquals(2020L, lastEntry.lastDataOffset)
    }

    @Test
    def testProducerSequenceInvalidWrapAround(): Unit = {
        val epoch = 15.toShort
        val sequence = Int.MaxValue
        val offset = 735L
        append(stateManager, producerId, epoch, sequence, offset, origin = AppendOrigin.REPLICATION)
        assertThrows(classOf[OutOfOrderSequenceException], () => append(stateManager, producerId, epoch, 1, offset + 500))
    }

    @Test
    def testNoValidationOnFirstEntryWhenLoadingLog(): Unit = {
        val epoch = 5.toShort
        val sequence = 16
        val offset = 735L
        append(stateManager, producerId, epoch, sequence, offset, origin = AppendOrigin.REPLICATION)

        val maybeLastEntry = stateManager.lastEntry(producerId)
        assertTrue(maybeLastEntry.isPresent)

        val lastEntry = maybeLastEntry.get
        assertEquals(epoch, lastEntry.producerEpoch)
        assertEquals(sequence, lastEntry.firstSeq)
        assertEquals(sequence, lastEntry.lastSeq)
        assertEquals(offset, lastEntry.lastDataOffset)
        assertEquals(offset, lastEntry.firstDataOffset)
    }

    @Test
    def testControlRecordBumpsProducerEpoch(): Unit = {
        val producerEpoch = 0.toShort
        append(stateManager, producerId, producerEpoch, 0, 0L)

        val bumpedProducerEpoch = 1.toShort
        appendEndTxnMarker(stateManager, producerId, bumpedProducerEpoch, ControlRecordType.ABORT, 1L)

        val maybeLastEntry = stateManager.lastEntry(producerId)
        assertTrue(maybeLastEntry.isPresent())

        val lastEntry = maybeLastEntry.get
        assertEquals(bumpedProducerEpoch, lastEntry.producerEpoch)
        assertEquals(OptionalLong.empty(), lastEntry.currentTxnFirstOffset)
        assertEquals(RecordBatch.NO_SEQUENCE, lastEntry.firstSeq)
        assertEquals(RecordBatch.NO_SEQUENCE, lastEntry.lastSeq)

        // should be able to append with the new epoch if we start at sequence 0
        append(stateManager, producerId, bumpedProducerEpoch, 0, 2L)
        assertEquals(Optional.of(0L), stateManager.lastEntry(producerId).map[Long](_.firstSeq))
    }

    @Test
    def testTxnFirstOffsetMetadataCached(): Unit = {
        val producerEpoch = 0.toShort
        val offset = 992342L
        val seq = 0
        val producerAppendInfo = new ProducerAppendInfo(partition, producerId, ProducerStateEntry.empty(producerId), AppendOrigin.CLIENT,
            stateManager.maybeCreateVerificationStateEntry(producerId, seq, producerEpoch))

        val firstOffsetMetadata = new LogOffsetMetadata(offset, 990000L, 234224)
        producerAppendInfo.appendDataBatch(producerEpoch, seq, seq, time.milliseconds(),
            firstOffsetMetadata, offset, true)
        stateManager.update(producerAppendInfo)

        assertEquals(Optional.of(firstOffsetMetadata), stateManager.firstUnstableOffset())
    }

    @Test
    def testSkipEmptyTransactions(): Unit = {
        val producerEpoch = 0.toShort
        val coordinatorEpoch = 27
        val seq = new AtomicInteger(0)

        def appendEndTxn(
            recordType: ControlRecordType,
            offset: Long,
            appendInfo: ProducerAppendInfo
        ): Option[CompletedTxn] = {
            appendInfo.appendEndTxnMarker(new EndTransactionMarker(recordType, coordinatorEpoch),
                producerEpoch, offset, time.milliseconds()).asScala
        }

        def appendData(
            startOffset: Long,
            endOffset: Long,
            appendInfo: ProducerAppendInfo
        ): Unit = {
            val count = (endOffset - startOffset).toInt
            appendInfo.appendDataBatch(producerEpoch, seq.get(), seq.addAndGet(count), time.milliseconds(),
                new LogOffsetMetadata(startOffset), endOffset, true)
            seq.incrementAndGet()
        }

        // Start one transaction in a separate append
        val firstAppend = stateManager.prepareUpdate(producerId, AppendOrigin.CLIENT)
        appendData(16L, 20L, firstAppend)
        assertTxnMetadataEquals(new TxnMetadata(producerId, 16L), firstAppend.startedTransactions.get(0))
        stateManager.update(firstAppend)
        stateManager.onHighWatermarkUpdated(21L)
        assertEquals(Optional.of(new LogOffsetMetadata(16L)), stateManager.firstUnstableOffset)

        // Now do a single append which completes the old transaction, mixes in
        // some empty transactions, one non-empty complete transaction, and one
        // incomplete transaction
        val secondAppend = stateManager.prepareUpdate(producerId, AppendOrigin.CLIENT)
        val firstCompletedTxn = appendEndTxn(ControlRecordType.COMMIT, 21, secondAppend)
        assertEquals(Some(new CompletedTxn(producerId, 16L, 21, false)), firstCompletedTxn)
        assertEquals(None, appendEndTxn(ControlRecordType.COMMIT, 22, secondAppend))
        assertEquals(None, appendEndTxn(ControlRecordType.ABORT, 23, secondAppend))
        appendData(24L, 27L, secondAppend)
        val secondCompletedTxn = appendEndTxn(ControlRecordType.ABORT, 28L, secondAppend)
        assertTrue(secondCompletedTxn.isDefined)
        assertEquals(None, appendEndTxn(ControlRecordType.ABORT, 29L, secondAppend))
        appendData(30L, 31L, secondAppend)

        val size = secondAppend.startedTransactions.size
        assertEquals(2, size)
        assertTxnMetadataEquals(new TxnMetadata(producerId, new LogOffsetMetadata(24L)), secondAppend.startedTransactions.get(0))
        assertTxnMetadataEquals(new TxnMetadata(producerId, new LogOffsetMetadata(30L)), secondAppend.startedTransactions.get(size - 1))
        stateManager.update(secondAppend)
        stateManager.completeTxn(firstCompletedTxn.get)
        stateManager.completeTxn(secondCompletedTxn.get)
        stateManager.onHighWatermarkUpdated(32L)
        assertEquals(Optional.of(new LogOffsetMetadata(30L)), stateManager.firstUnstableOffset)
    }

    def assertTxnMetadataEquals(expected: java.util.List[TxnMetadata], actual: java.util.List[TxnMetadata]): Unit = {
        val expectedIter = expected.iterator()
        val actualIter = actual.iterator()
        assertEquals(expected.size(), actual.size())
        while (expectedIter.hasNext && actualIter.hasNext) {
            assertTxnMetadataEquals(expectedIter.next(), actualIter.next())
        }
    }

    def assertTxnMetadataEquals(expected: TxnMetadata, actual: TxnMetadata): Unit = {
        assertEquals(expected.producerId, actual.producerId)
        assertEquals(expected.firstOffset, actual.firstOffset)
        assertEquals(expected.lastOffset, actual.lastOffset)
    }

    @Test
    def testHasLateTransaction(): Unit = {
        val producerId1 = 39L
        val epoch1 = 2.toShort

        val producerId2 = 57L
        val epoch2 = 9.toShort

        // Start two transactions with a delay between them
        append(stateManager, producerId1, epoch1, seq = 0, offset = 100, isTransactional = true)
        assertFalse(stateManager.hasLateTransaction(time.milliseconds()))

        time.sleep(500)
        append(stateManager, producerId2, epoch2, seq = 0, offset = 150, isTransactional = true)
        assertFalse(stateManager.hasLateTransaction(time.milliseconds()))

        // Only the first transaction is late
        time.sleep(lateTransactionTimeoutMs - 500 + 1)
        assertTrue(stateManager.hasLateTransaction(time.milliseconds()))

        // Both transactions are now late
        time.sleep(500)
        assertTrue(stateManager.hasLateTransaction(time.milliseconds()))

        // Finish the first transaction
        appendEndTxnMarker(stateManager, producerId1, epoch1, ControlRecordType.COMMIT, offset = 200)
        assertTrue(stateManager.hasLateTransaction(time.milliseconds()))

        // Now finish the second transaction
        appendEndTxnMarker(stateManager, producerId2, epoch2, ControlRecordType.COMMIT, offset = 250)
        assertFalse(stateManager.hasLateTransaction(time.milliseconds()))
    }

    @Test
    def testHasLateTransactionInitializedAfterReload(): Unit = {
        val producerId1 = 39L
        val epoch1 = 2.toShort

        val producerId2 = 57L
        val epoch2 = 9.toShort

        // Start two transactions with a delay between them
        append(stateManager, producerId1, epoch1, seq = 0, offset = 100, isTransactional = true)
        assertFalse(stateManager.hasLateTransaction(time.milliseconds()))

        time.sleep(500)
        append(stateManager, producerId2, epoch2, seq = 0, offset = 150, isTransactional = true)
        assertFalse(stateManager.hasLateTransaction(time.milliseconds()))

        // Take a snapshot and reload the state
        stateManager.takeSnapshot()
        time.sleep(lateTransactionTimeoutMs - 500 + 1)
        assertTrue(stateManager.hasLateTransaction(time.milliseconds()))

        // After reloading from the snapshot, the transaction should still be considered late
        val reloadedStateManager = new ElasticProducerStateManager(partition, logDir, maxTransactionTimeoutMs,
            producerStateManagerConfig, time, snapshotsMap, _ => CompletableFuture.completedFuture(null))
        reloadedStateManager.truncateAndReload(0L, stateManager.mapEndOffset, time.milliseconds())
        assertTrue(reloadedStateManager.hasLateTransaction(time.milliseconds()))
    }

    @Test
    def testHasLateTransactionUpdatedAfterPartialTruncation(): Unit = {
        val producerId = 39L
        val epoch = 2.toShort

        // Start one transaction and sleep until it is late
        append(stateManager, producerId, epoch, seq = 0, offset = 100, isTransactional = true)
        assertFalse(stateManager.hasLateTransaction(time.milliseconds()))
        time.sleep(lateTransactionTimeoutMs + 1)
        assertTrue(stateManager.hasLateTransaction(time.milliseconds()))

        // After truncation, the ongoing transaction will be cleared
        stateManager.truncateAndReload(0, 80, time.milliseconds())
        assertFalse(stateManager.hasLateTransaction(time.milliseconds()))
    }

    @Test
    def testHasLateTransactionUpdatedAfterFullTruncation(): Unit = {
        val producerId = 39L
        val epoch = 2.toShort

        // Start one transaction and sleep until it is late
        append(stateManager, producerId, epoch, seq = 0, offset = 100, isTransactional = true)
        assertFalse(stateManager.hasLateTransaction(time.milliseconds()))
        time.sleep(lateTransactionTimeoutMs + 1)
        assertTrue(stateManager.hasLateTransaction(time.milliseconds()))

        // After truncation, the ongoing transaction will be cleared
        stateManager.truncateFullyAndStartAt(150L)
        assertFalse(stateManager.hasLateTransaction(time.milliseconds()))
    }

    @Test
    def testLastStableOffsetCompletedTxn(): Unit = {
        val producerEpoch = 0.toShort
        val segmentBaseOffset = 990000L

        def beginTxn(producerId: Long, startOffset: Long): Unit = {
            val relativeOffset = (startOffset - segmentBaseOffset).toInt
            val producerAppendInfo = new ProducerAppendInfo(
                partition,
                producerId,
                ProducerStateEntry.empty(producerId),
                AppendOrigin.CLIENT,
                stateManager.maybeCreateVerificationStateEntry(producerId, 0, producerEpoch)
            )
            val firstOffsetMetadata = new LogOffsetMetadata(startOffset, segmentBaseOffset, 50 * relativeOffset)
            producerAppendInfo.appendDataBatch(producerEpoch, 0, 0, time.milliseconds(),
                firstOffsetMetadata, startOffset, true)
            stateManager.update(producerAppendInfo)
        }

        val producerId1 = producerId
        val startOffset1 = 992342L
        beginTxn(producerId1, startOffset1)

        val producerId2 = producerId + 1
        val startOffset2 = startOffset1 + 25
        beginTxn(producerId2, startOffset2)

        val producerId3 = producerId + 2
        val startOffset3 = startOffset1 + 57
        beginTxn(producerId3, startOffset3)

        val lastOffset1 = startOffset3 + 15
        val completedTxn1 = new CompletedTxn(producerId1, startOffset1, lastOffset1, false)
        assertEquals(startOffset2, stateManager.lastStableOffset(completedTxn1))
        stateManager.completeTxn(completedTxn1)
        stateManager.onHighWatermarkUpdated(lastOffset1 + 1)

        assertEquals(Optional.of(startOffset2), stateManager.firstUnstableOffset.map[Long](x => x.messageOffset))

        val lastOffset3 = lastOffset1 + 20
        val completedTxn3 = new CompletedTxn(producerId3, startOffset3, lastOffset3, false)
        assertEquals(startOffset2, stateManager.lastStableOffset(completedTxn3))
        stateManager.completeTxn(completedTxn3)
        stateManager.onHighWatermarkUpdated(lastOffset3 + 1)
        assertEquals(Optional.of(startOffset2), stateManager.firstUnstableOffset.map[Long](x => x.messageOffset))

        val lastOffset2 = lastOffset3 + 78
        val completedTxn2 = new CompletedTxn(producerId2, startOffset2, lastOffset2, false)
        assertEquals(lastOffset2 + 1, stateManager.lastStableOffset(completedTxn2))
        stateManager.completeTxn(completedTxn2)
        stateManager.onHighWatermarkUpdated(lastOffset2 + 1)
        assertEquals(Optional.empty(), stateManager.firstUnstableOffset)
    }

    @Test
    def testPrepareUpdateDoesNotMutate(): Unit = {
        val producerEpoch = 0.toShort

        val appendInfo = stateManager.prepareUpdate(producerId, AppendOrigin.CLIENT)
        appendInfo.appendDataBatch(producerEpoch, 0, 5, time.milliseconds(),
            new LogOffsetMetadata(15L), 20L, false)
        assertEquals(Optional.empty(), stateManager.lastEntry(producerId))
        stateManager.update(appendInfo)
        assertTrue(stateManager.lastEntry(producerId).isPresent())

        val nextAppendInfo = stateManager.prepareUpdate(producerId, AppendOrigin.CLIENT)
        nextAppendInfo.appendDataBatch(producerEpoch, 6, 10, time.milliseconds(),
            new LogOffsetMetadata(26L), 30L, false)
        assertTrue(stateManager.lastEntry(producerId).isPresent())

        var lastEntry = stateManager.lastEntry(producerId).get
        assertEquals(0, lastEntry.firstSeq)
        assertEquals(5, lastEntry.lastSeq)
        assertEquals(20L, lastEntry.lastDataOffset)

        stateManager.update(nextAppendInfo)
        lastEntry = stateManager.lastEntry(producerId).get
        assertEquals(0, lastEntry.firstSeq)
        assertEquals(10, lastEntry.lastSeq)
        assertEquals(30L, lastEntry.lastDataOffset)
    }

    @Test
    def updateProducerTransactionState(): Unit = {
        val producerEpoch = 0.toShort
        val coordinatorEpoch = 15
        val offset = 9L
        append(stateManager, producerId, producerEpoch, 0, offset)

        val appendInfo = stateManager.prepareUpdate(producerId, AppendOrigin.CLIENT)
        appendInfo.appendDataBatch(producerEpoch, 1, 5, time.milliseconds(),
            new LogOffsetMetadata(16L), 20L, true)
        var lastEntry = appendInfo.toEntry
        assertEquals(producerEpoch, lastEntry.producerEpoch)
        assertEquals(1, lastEntry.firstSeq)
        assertEquals(5, lastEntry.lastSeq)
        assertEquals(16L, lastEntry.firstDataOffset)
        assertEquals(20L, lastEntry.lastDataOffset)
        assertEquals(OptionalLong.of(16L), lastEntry.currentTxnFirstOffset)
        assertTxnMetadataEquals(java.util.Arrays.asList(new TxnMetadata(producerId, 16L)), appendInfo.startedTransactions)

        appendInfo.appendDataBatch(producerEpoch, 6, 10, time.milliseconds(),
            new LogOffsetMetadata(26L), 30L, true)
        lastEntry = appendInfo.toEntry
        assertEquals(producerEpoch, lastEntry.producerEpoch)
        assertEquals(1, lastEntry.firstSeq)
        assertEquals(10, lastEntry.lastSeq)
        assertEquals(16L, lastEntry.firstDataOffset)
        assertEquals(30L, lastEntry.lastDataOffset)
        assertEquals(OptionalLong.of(16L), lastEntry.currentTxnFirstOffset)
        assertTxnMetadataEquals(util.Arrays.asList(new TxnMetadata(producerId, 16L)), appendInfo.startedTransactions)

        val endTxnMarker = new EndTransactionMarker(ControlRecordType.COMMIT, coordinatorEpoch)
        val completedTxnOpt = appendInfo.appendEndTxnMarker(endTxnMarker, producerEpoch, 40L, time.milliseconds())
        assertTrue(completedTxnOpt.isPresent)

        val completedTxn = completedTxnOpt.get
        assertEquals(producerId, completedTxn.producerId)
        assertEquals(16L, completedTxn.firstOffset)
        assertEquals(40L, completedTxn.lastOffset)
        assertFalse(completedTxn.isAborted)

        lastEntry = appendInfo.toEntry
        assertEquals(producerEpoch, lastEntry.producerEpoch)
        // verify that appending the transaction marker doesn't affect the metadata of the cached record batches.
        assertEquals(1, lastEntry.firstSeq)
        assertEquals(10, lastEntry.lastSeq)
        assertEquals(16L, lastEntry.firstDataOffset)
        assertEquals(30L, lastEntry.lastDataOffset)
        assertEquals(coordinatorEpoch, lastEntry.coordinatorEpoch)
        assertEquals(OptionalLong.empty(), lastEntry.currentTxnFirstOffset)
        assertTxnMetadataEquals(java.util.Arrays.asList(new TxnMetadata(producerId, 16L)), appendInfo.startedTransactions)
    }

    @Test
    def testOutOfSequenceAfterControlRecordEpochBump(): Unit = {
        val epoch = 0.toShort
        append(stateManager, producerId, epoch, 0, 0L, isTransactional = true)
        append(stateManager, producerId, epoch, 1, 1L, isTransactional = true)

        val bumpedEpoch = 1.toShort
        appendEndTxnMarker(stateManager, producerId, bumpedEpoch, ControlRecordType.ABORT, 1L)

        // next append is invalid since we expect the sequence to be reset
        assertThrows(classOf[OutOfOrderSequenceException],
            () => append(stateManager, producerId, bumpedEpoch, 2, 2L, isTransactional = true))

        assertThrows(classOf[OutOfOrderSequenceException],
            () => append(stateManager, producerId, (bumpedEpoch + 1).toShort, 2, 2L, isTransactional = true))

        // Append with the bumped epoch should be fine if starting from sequence 0
        append(stateManager, producerId, bumpedEpoch, 0, 0L, isTransactional = true)
        assertEquals(bumpedEpoch, stateManager.lastEntry(producerId).get.producerEpoch)
        assertEquals(0, stateManager.lastEntry(producerId).get.lastSeq)
    }

    @Test
    def testNonTransactionalAppendWithOngoingTransaction(): Unit = {
        val epoch = 0.toShort
        append(stateManager, producerId, epoch, 0, 0L, isTransactional = true)
        assertThrows(classOf[InvalidTxnStateException], () => append(stateManager, producerId, epoch, 1, 1L, isTransactional = false))
    }

    @Test
    def testTruncateAndReloadRemovesOutOfRangeSnapshots(): Unit = {
        val epoch = 0.toShort
        append(stateManager, producerId, epoch, 0, 0L)
        stateManager.takeSnapshot()
        append(stateManager, producerId, epoch, 1, 1L)
        stateManager.takeSnapshot()
        append(stateManager, producerId, epoch, 2, 2L)
        stateManager.takeSnapshot()
        append(stateManager, producerId, epoch, 3, 3L)
        stateManager.takeSnapshot()
        append(stateManager, producerId, epoch, 4, 4L)
        stateManager.takeSnapshot()

        stateManager.truncateAndReload(1L, 3L, time.milliseconds())

        assertEquals(OptionalLong.of(2L), stateManager.oldestSnapshotOffset)
        assertEquals(OptionalLong.of(3L), stateManager.latestSnapshotOffset)
    }

    @Test
    def testRecoverFromSnapshotUnfinishedTransaction(): Unit = {
        val epoch = 0.toShort
        append(stateManager, producerId, epoch, 0, 0L, isTransactional = true)
        append(stateManager, producerId, epoch, 1, 1L, isTransactional = true)

        stateManager.takeSnapshot()
        val recoveredMapping = new ElasticProducerStateManager(partition, logDir,
            maxTransactionTimeoutMs, producerStateManagerConfig, time, snapshotsMap, _ => CompletableFuture.completedFuture(null))
        recoveredMapping.truncateAndReload(0L, 3L, time.milliseconds)

        // The snapshot only persists the last appended batch metadata
        val loadedEntry = recoveredMapping.lastEntry(producerId)
        // AutoMQ will combine the batch metadata list to single one
        assertEquals(0, loadedEntry.get.firstDataOffset)
        assertEquals(0, loadedEntry.get.firstSeq)
        assertEquals(1, loadedEntry.get.lastDataOffset)
        assertEquals(1, loadedEntry.get.lastSeq)
        assertEquals(OptionalLong.of(0), loadedEntry.get.currentTxnFirstOffset)

        // entry added after recovery
        append(recoveredMapping, producerId, epoch, 2, 2L, isTransactional = true)
    }

    @Test
    def testRecoverFromSnapshotFinishedTransaction(): Unit = {
        val epoch = 0.toShort
        append(stateManager, producerId, epoch, 0, 0L, isTransactional = true)
        append(stateManager, producerId, epoch, 1, 1L, isTransactional = true)
        appendEndTxnMarker(stateManager, producerId, epoch, ControlRecordType.ABORT, offset = 2L)

        stateManager.takeSnapshot()
        val recoveredMapping = new ElasticProducerStateManager(partition, logDir,
            maxTransactionTimeoutMs, producerStateManagerConfig, time, snapshotsMap, _ => CompletableFuture.completedFuture(null))
        recoveredMapping.truncateAndReload(0L, 3L, time.milliseconds)

        // The snapshot only persists the last appended batch metadata
        val loadedEntry = recoveredMapping.lastEntry(producerId)
        // AutoMQ will combine the batch metadata list to single one
        assertEquals(0, loadedEntry.get.firstDataOffset)
        assertEquals(0, loadedEntry.get.firstSeq)
        assertEquals(1, loadedEntry.get.lastDataOffset)
        assertEquals(1, loadedEntry.get.lastSeq)
        assertEquals(OptionalLong.empty(), loadedEntry.get.currentTxnFirstOffset)
    }

    @Test
    def testRecoverFromSnapshotEmptyTransaction(): Unit = {
        val epoch = 0.toShort
        val appendTimestamp = time.milliseconds()
        appendEndTxnMarker(stateManager, producerId, epoch, ControlRecordType.ABORT,
            offset = 0L, timestamp = appendTimestamp)
        stateManager.takeSnapshot()

        val recoveredMapping = new ElasticProducerStateManager(partition, logDir,
            maxTransactionTimeoutMs, producerStateManagerConfig, time, snapshotsMap, _ => CompletableFuture.completedFuture(null))
        recoveredMapping.truncateAndReload(0L, 1L, time.milliseconds)

        val lastEntry = recoveredMapping.lastEntry(producerId)
        assertTrue(lastEntry.isPresent())
        assertEquals(appendTimestamp, lastEntry.get.lastTimestamp)
        assertEquals(OptionalLong.empty(), lastEntry.get.currentTxnFirstOffset)
    }

    @Test
    def testProducerStateAfterFencingAbortMarker(): Unit = {
        val epoch = 0.toShort
        append(stateManager, producerId, epoch, 0, 0L, isTransactional = true)
        appendEndTxnMarker(stateManager, producerId, (epoch + 1).toShort, ControlRecordType.ABORT, offset = 1L)

        val lastEntry = stateManager.lastEntry(producerId).get
        assertEquals(OptionalLong.empty(), lastEntry.currentTxnFirstOffset)
        assertEquals(-1, lastEntry.lastDataOffset)
        assertEquals(-1, lastEntry.firstDataOffset)

        // The producer should not be expired because we want to preserve fencing epochs
        stateManager.removeExpiredProducers(time.milliseconds())
        assertTrue(stateManager.lastEntry(producerId).isPresent())
    }

    @Test
    def testRemoveExpiredPidsOnReload(): Unit = {
        val epoch = 0.toShort
        append(stateManager, producerId, epoch, 0, 0L, 0)
        append(stateManager, producerId, epoch, 1, 1L, 1)

        stateManager.takeSnapshot()
        val recoveredMapping = new ElasticProducerStateManager(partition, logDir,
            maxTransactionTimeoutMs, producerStateManagerConfig, time, snapshotsMap, _ => CompletableFuture.completedFuture(null))
        recoveredMapping.truncateAndReload(0L, 1L, 70000)

        // entry added after recovery. The pid should be expired now, and would not exist in the pid mapping. Hence
        // we should accept the append and add the pid back in
        assertThrows(classOf[OutOfOrderSequenceException], () => append(recoveredMapping, producerId, epoch, 2, 2L, 70001))

        time.sleep(AWAIT_SEQ_ZERO_TIMEOUT)
        append(recoveredMapping, producerId, epoch, 2, 2L, 70001)

        assertEquals(1, recoveredMapping.activeProducers.size)
        assertEquals(2, recoveredMapping.activeProducers.values().iterator().next().lastSeq)
        assertEquals(3L, recoveredMapping.mapEndOffset)
    }

    @Test
    def testAcceptAppendWithoutProducerStateOnReplica(): Unit = {
        val epoch = 0.toShort
        append(stateManager, producerId, epoch, 0, 0L, 0)
        append(stateManager, producerId, epoch, 1, 1L, 1)

        stateManager.takeSnapshot()
        val recoveredMapping = new ElasticProducerStateManager(partition, logDir,
            maxTransactionTimeoutMs, producerStateManagerConfig, time, snapshotsMap, _ => CompletableFuture.completedFuture(null))
        recoveredMapping.truncateAndReload(0L, 1L, 70000)

        val sequence = 2
        // entry added after recovery. The pid should be expired now, and would not exist in the pid mapping. Nonetheless
        // the append on a replica should be accepted with the local producer state updated to the appended value.
        assertFalse(recoveredMapping.activeProducers.containsKey(producerId))
        append(recoveredMapping, producerId, epoch, sequence, 2L, 70001, origin = AppendOrigin.REPLICATION)
        assertTrue(recoveredMapping.activeProducers.containsKey(producerId))
        val producerStateEntry = recoveredMapping.activeProducers.get(producerId)
        assertEquals(epoch, producerStateEntry.producerEpoch)
        assertEquals(sequence, producerStateEntry.firstSeq)
        assertEquals(sequence, producerStateEntry.lastSeq)
    }

    @Test
    def testAcceptAppendWithSequenceGapsOnReplica(): Unit = {
        val epoch = 0.toShort
        append(stateManager, producerId, epoch, 0, 0L, 0)
        val outOfOrderSequence = 3

        // First we ensure that we raise an OutOfOrderSequenceException is raised when the append comes from a client.
        assertThrows(classOf[OutOfOrderSequenceException], () => append(stateManager, producerId, epoch, outOfOrderSequence, 1L, 1, origin = AppendOrigin.CLIENT))
        assertTrue(stateManager.activeProducers.containsKey(producerId))
        val producerStateEntry = stateManager.activeProducers.get(producerId)
        assertNotNull(producerStateEntry)
        assertEquals(0L, producerStateEntry.lastSeq)

        append(stateManager, producerId, epoch, outOfOrderSequence, 1L, 1, origin = AppendOrigin.REPLICATION)
        val producerStateEntryForReplication = stateManager.activeProducers.get(producerId)
        assertNotNull(producerStateEntryForReplication)
        assertEquals(outOfOrderSequence, producerStateEntryForReplication.lastSeq)
    }

    @Test
    def testDeleteSnapshotsBefore(): Unit = {
        val epoch = 0.toShort
        append(stateManager, producerId, epoch, 0, 0L)
        append(stateManager, producerId, epoch, 1, 1L)
        stateManager.takeSnapshot()
        assertEquals(1, snapshotsMap.size())
        assertEquals(Set(2), currentSnapshotOffsets)

        append(stateManager, producerId, epoch, 2, 2L)
        stateManager.takeSnapshot()
        assertEquals(2, snapshotsMap.size())
        assertEquals(Set(2, 3), currentSnapshotOffsets)

        stateManager.deleteSnapshotsBefore(3L)
        assertEquals(1, snapshotsMap.size())
        assertEquals(Set(3), currentSnapshotOffsets)

        stateManager.deleteSnapshotsBefore(4L)
        assertEquals(0, snapshotsMap.size())
        assertEquals(Set(), currentSnapshotOffsets)
    }

    @Test
    def testTruncateFullyAndStartAt(): Unit = {
        val epoch = 0.toShort

        append(stateManager, producerId, epoch, 0, 0L)
        append(stateManager, producerId, epoch, 1, 1L)
        stateManager.takeSnapshot()
        assertEquals(1, snapshotsMap.size())
        assertEquals(Set(2), currentSnapshotOffsets)

        append(stateManager, producerId, epoch, 2, 2L)
        stateManager.takeSnapshot()
        assertEquals(2, snapshotsMap.size())
        assertEquals(Set(2, 3), currentSnapshotOffsets)

        stateManager.truncateFullyAndStartAt(0L)

        assertEquals(0, snapshotsMap.size())
        assertEquals(Set(), currentSnapshotOffsets)

        append(stateManager, producerId, epoch, 0, 0L)
        stateManager.takeSnapshot()
        assertEquals(1, snapshotsMap.size())
        assertEquals(Set(1), currentSnapshotOffsets)
    }

    @Test
    def testFirstUnstableOffsetAfterTruncation(): Unit = {
        val epoch = 0.toShort
        val sequence = 0

        append(stateManager, producerId, epoch, sequence, offset = 99, isTransactional = true)
        assertEquals(Optional.of(99L), stateManager.firstUnstableOffset.map[Long](x => x.messageOffset))
        stateManager.takeSnapshot()

        appendEndTxnMarker(stateManager, producerId, epoch, ControlRecordType.COMMIT, offset = 105)
        stateManager.onHighWatermarkUpdated(106)
        assertEquals(Optional.empty(), stateManager.firstUnstableOffset.map[Long](x => x.messageOffset))
        stateManager.takeSnapshot()

        append(stateManager, producerId, epoch, sequence + 1, offset = 106)
        stateManager.truncateAndReload(0L, 106, time.milliseconds())
        assertEquals(Optional.empty(), stateManager.firstUnstableOffset.map[Long](x => x.messageOffset))

        stateManager.truncateAndReload(0L, 100L, time.milliseconds())
        assertEquals(Optional.of(99L), stateManager.firstUnstableOffset.map[Long](x => x.messageOffset))
    }

    @Test
    def testLoadFromSnapshotRetainsNonExpiredProducers(): Unit = {
        val epoch = 0.toShort
        val pid1 = 1L
        val pid2 = 2L

        append(stateManager, pid1, epoch, 0, 0L)
        append(stateManager, pid2, epoch, 0, 1L)
        stateManager.takeSnapshot()
        assertEquals(2, stateManager.activeProducers.size)

        stateManager.truncateAndReload(1L, 2L, time.milliseconds())
        assertEquals(2, stateManager.activeProducers.size)

        val entry1 = stateManager.lastEntry(pid1)
        assertTrue(entry1.isPresent)
        assertEquals(0, entry1.get.lastSeq)
        assertEquals(0L, entry1.get.lastDataOffset)

        val entry2 = stateManager.lastEntry(pid2)
        assertTrue(entry2.isPresent)
        assertEquals(0, entry2.get.lastSeq)
        assertEquals(1L, entry2.get.lastDataOffset)
    }

    @Test
    def testSkipSnapshotIfOffsetUnchanged(): Unit = {
        val epoch = 0.toShort
        append(stateManager, producerId, epoch, 0, 0L, 0L)

        stateManager.takeSnapshot()
        assertEquals(1, snapshotsMap.size())
        assertEquals(Set(1), currentSnapshotOffsets)

        // nothing changed so there should be no new snapshot
        stateManager.takeSnapshot()
        assertEquals(1, snapshotsMap.size())
        assertEquals(Set(1), currentSnapshotOffsets)
    }

    @Test
    def testPidExpirationTimeout(): Unit = {
        val epoch = 5.toShort
        val sequence = 0
        append(stateManager, producerId, epoch, sequence, 1L)
        time.sleep(producerStateManagerConfig.producerIdExpirationMs + 1)
        stateManager.removeExpiredProducers(time.milliseconds)
        append(stateManager, producerId, epoch, sequence + 1, 2L)
        assertEquals(1, stateManager.activeProducers.size)
        assertEquals(sequence + 1, stateManager.activeProducers.values().iterator().next().lastSeq)
        assertEquals(3L, stateManager.mapEndOffset)
    }

    @Test
    def testFirstUnstableOffset(): Unit = {
        val epoch = 5.toShort
        val sequence = 0

        assertEquals(OptionalLong.empty(), stateManager.firstUndecidedOffset)

        append(stateManager, producerId, epoch, sequence, offset = 99, isTransactional = true)
        assertEquals(OptionalLong.of(99L), stateManager.firstUndecidedOffset)
        assertEquals(Optional.of(99L), stateManager.firstUnstableOffset.map[Long](x => x.messageOffset))

        val anotherPid = 2L
        append(stateManager, anotherPid, epoch, sequence, offset = 105, isTransactional = true)
        assertEquals(OptionalLong.of(99L), stateManager.firstUndecidedOffset)
        assertEquals(Optional.of(99L), stateManager.firstUnstableOffset.map[Long](x => x.messageOffset))

        appendEndTxnMarker(stateManager, producerId, epoch, ControlRecordType.COMMIT, offset = 109)
        assertEquals(OptionalLong.of(105L), stateManager.firstUndecidedOffset)
        assertEquals(Optional.of(99L), stateManager.firstUnstableOffset.map[Long](x => x.messageOffset))

        stateManager.onHighWatermarkUpdated(100L)
        assertEquals(Optional.of(99L), stateManager.firstUnstableOffset.map[Long](x => x.messageOffset))

        stateManager.onHighWatermarkUpdated(110L)
        assertEquals(Optional.of(105L), stateManager.firstUnstableOffset.map[Long](x => x.messageOffset))

        appendEndTxnMarker(stateManager, anotherPid, epoch, ControlRecordType.ABORT, offset = 112)
        assertEquals(OptionalLong.empty(), stateManager.firstUndecidedOffset)
        assertEquals(Optional.of(105L), stateManager.firstUnstableOffset.map[Long](x => x.messageOffset))

        stateManager.onHighWatermarkUpdated(113L)
        assertEquals(Optional.empty(), stateManager.firstUnstableOffset.map[Long](x => x.messageOffset))
    }

    @Test
    def testProducersWithOngoingTransactionsDontExpire(): Unit = {
        val epoch = 5.toShort
        val sequence = 0

        append(stateManager, producerId, epoch, sequence, offset = 99, isTransactional = true)
        assertEquals(OptionalLong.of(99L), stateManager.firstUndecidedOffset)

        time.sleep(producerStateManagerConfig.producerIdExpirationMs + 1)
        stateManager.removeExpiredProducers(time.milliseconds)

        assertTrue(stateManager.lastEntry(producerId).isPresent())
        assertEquals(OptionalLong.of(99L), stateManager.firstUndecidedOffset)

        stateManager.removeExpiredProducers(time.milliseconds)
        assertTrue(stateManager.lastEntry(producerId).isPresent)
    }

    @Test
    def testSequenceNotValidatedForGroupMetadataTopic(): Unit = {
        val partition = new TopicPartition(Topic.GROUP_METADATA_TOPIC_NAME, 0)
        val stateManager = new ElasticProducerStateManager(partition, logDir,
            maxTransactionTimeoutMs, producerStateManagerConfig, time, snapshotsMap, _ => CompletableFuture.completedFuture(null))

        val epoch = 0.toShort
        append(stateManager, producerId, epoch, RecordBatch.NO_SEQUENCE, offset = 99,
            isTransactional = true, origin = AppendOrigin.COORDINATOR)
        append(stateManager, producerId, epoch, RecordBatch.NO_SEQUENCE, offset = 100,
            isTransactional = true, origin = AppendOrigin.COORDINATOR)
    }

    @Test
    def testOldEpochForControlRecord(): Unit = {
        val epoch = 5.toShort
        val sequence = 0

        assertEquals(OptionalLong.empty(), stateManager.firstUndecidedOffset)

        append(stateManager, producerId, epoch, sequence, offset = 99, isTransactional = true)
        assertThrows(classOf[InvalidProducerEpochException], () => appendEndTxnMarker(stateManager, producerId, 3.toShort,
            ControlRecordType.COMMIT, offset=100))
    }

    @Test
    def testCoordinatorFencing(): Unit = {
        val epoch = 5.toShort
        val sequence = 0

        append(stateManager, producerId, epoch, sequence, offset = 99, isTransactional = true)
        appendEndTxnMarker(stateManager, producerId, epoch, ControlRecordType.COMMIT, offset = 100, coordinatorEpoch = 1)

        val lastEntry = stateManager.lastEntry(producerId)
        assertEquals(Optional.of(1), lastEntry.map[Int](x => x.coordinatorEpoch))

        // writing with the current epoch is allowed
        appendEndTxnMarker(stateManager, producerId, epoch, ControlRecordType.COMMIT, offset = 101, coordinatorEpoch = 1)

        // bumping the epoch is allowed
        appendEndTxnMarker(stateManager, producerId, epoch, ControlRecordType.COMMIT, offset = 102, coordinatorEpoch = 2)

        // old epochs are not allowed
        assertThrows(classOf[TransactionCoordinatorFencedException], () => appendEndTxnMarker(stateManager, producerId, epoch, ControlRecordType.COMMIT, offset = 103, coordinatorEpoch = 1))
    }

    @Test
    def testCoordinatorFencedAfterReload(): Unit = {
        val producerEpoch = 0.toShort
        append(stateManager, producerId, producerEpoch, 0, offset = 99, isTransactional = true)
        appendEndTxnMarker(stateManager, producerId, producerEpoch, ControlRecordType.COMMIT, offset = 100, coordinatorEpoch = 1)
        stateManager.takeSnapshot()

        val recoveredMapping = new ElasticProducerStateManager(partition, logDir,
            maxTransactionTimeoutMs, producerStateManagerConfig, time, snapshotsMap, _ => CompletableFuture.completedFuture(null))
        recoveredMapping.truncateAndReload(0L, 2L, 70000)

        // append from old coordinator should be rejected
        assertThrows(classOf[TransactionCoordinatorFencedException], () => appendEndTxnMarker(stateManager, producerId,
            producerEpoch, ControlRecordType.COMMIT, offset = 100, coordinatorEpoch = 0))
    }

    @Test
    def testAppendEmptyControlBatch(): Unit = {
        val producerId = 23423L
        val baseOffset = 15

        val batch: RecordBatch = mock(classOf[RecordBatch])
        when(batch.isControlBatch).thenReturn(true)
        when(batch.iterator).thenReturn(Collections.emptyIterator[Record])

        // Appending the empty control batch should not throw and a new transaction shouldn't be started
        append(stateManager, producerId, baseOffset, batch, origin = AppendOrigin.CLIENT)
        assertEquals(OptionalLong.empty(), stateManager.lastEntry(producerId).get.currentTxnFirstOffset)
    }

    @Test
    def testEntryForVerification(): Unit = {
        val originalEntry = stateManager.maybeCreateVerificationStateEntry(producerId, 0, 0)
        val originalEntryVerificationGuard = originalEntry.verificationGuard()

        def verifyEntry(producerId: Long, newEntry: VerificationStateEntry): Unit = {
            val entry = stateManager.verificationStateEntry(producerId)
            assertEquals(originalEntryVerificationGuard, entry.verificationGuard)
            assertEquals(entry.verificationGuard, newEntry.verificationGuard)
        }

        // If we already have an entry, reuse it.
        val updatedEntry = stateManager.maybeCreateVerificationStateEntry(producerId, 0, 0)
        verifyEntry(producerId, updatedEntry)

        // Add the transactional data and clear the entry.
        append(stateManager, producerId, 0, 0, offset = 0, isTransactional = true)
        stateManager.clearVerificationStateEntry(producerId)
        assertNull(stateManager.verificationStateEntry(producerId))
    }

    @Test
    def testSequenceAndEpochInVerificationEntry(): Unit = {
        val originalEntry = stateManager.maybeCreateVerificationStateEntry(producerId, 1, 0)
        val originalEntryVerificationGuard = originalEntry.verificationGuard()

        def verifyEntry(producerId: Long, newEntry: VerificationStateEntry, expectedSequence: Int, expectedEpoch: Short): Unit = {
            val entry = stateManager.verificationStateEntry(producerId)
            assertEquals(originalEntryVerificationGuard, entry.verificationGuard)
            assertEquals(entry.verificationGuard, newEntry.verificationGuard)
            assertEquals(expectedSequence, entry.lowestSequence)
            assertEquals(expectedEpoch, entry.epoch)
        }
        verifyEntry(producerId, originalEntry, 1, 0)

        // If we see a lower sequence, update to the lower one.
        val updatedEntry = stateManager.maybeCreateVerificationStateEntry(producerId, 0, 0)
        verifyEntry(producerId, updatedEntry, 0, 0)

        // If we see a new epoch that is higher, update the sequence.
        val updatedEntryNewEpoch = stateManager.maybeCreateVerificationStateEntry(producerId, 2, 1)
        verifyEntry(producerId, updatedEntryNewEpoch, 2, 1)

        // Ignore a lower epoch.
        val updatedEntryOldEpoch = stateManager.maybeCreateVerificationStateEntry(producerId, 0, 0)
        verifyEntry(producerId, updatedEntryOldEpoch, 2, 1)
    }

    @ParameterizedTest
    @ValueSource(booleans = Array(true, false))
    def testThrowOutOfOrderSequenceWithVerificationSequenceCheck(dynamicallyDisable: Boolean): Unit = {
        val originalEntry = stateManager.maybeCreateVerificationStateEntry(producerId, 0, 0)

        // Even if we dynamically disable, we should still execute the sequence check if we have an entry
        if (dynamicallyDisable)
            producerStateManagerConfig.setTransactionVerificationEnabled(false)

        // Trying to append with a higher sequence should fail
        assertThrows(classOf[OutOfOrderSequenceException], () => append(stateManager, producerId, 0, 4, offset = 0, isTransactional = true))

        assertEquals(originalEntry, stateManager.verificationStateEntry(producerId))
    }

    @Test
    def testVerificationStateEntryExpiration(): Unit = {
        val originalEntry = stateManager.maybeCreateVerificationStateEntry(producerId, 0, 0)

        // Before timeout we do not remove. Note: Accessing the verification entry does not update the time.
        time.sleep(producerStateManagerConfig.producerIdExpirationMs / 2)
        stateManager.removeExpiredProducers(time.milliseconds())
        assertEquals(originalEntry, stateManager.verificationStateEntry(producerId))

        time.sleep((producerStateManagerConfig.producerIdExpirationMs / 2) + 1)
        stateManager.removeExpiredProducers(time.milliseconds())
        assertNull(stateManager.verificationStateEntry(producerId))
    }

    private def appendEndTxnMarker(mapping: ProducerStateManager,
        producerId: Long,
        producerEpoch: Short,
        controlType: ControlRecordType,
        offset: Long,
        coordinatorEpoch: Int = 0,
        timestamp: Long = time.milliseconds()): Option[CompletedTxn] = {
        val producerAppendInfo = stateManager.prepareUpdate(producerId, AppendOrigin.COORDINATOR)
        val endTxnMarker = new EndTransactionMarker(controlType, coordinatorEpoch)
        val completedTxnOpt = producerAppendInfo.appendEndTxnMarker(endTxnMarker, producerEpoch, offset, timestamp).asScala
        mapping.update(producerAppendInfo)
        completedTxnOpt.foreach(mapping.completeTxn)
        mapping.updateMapEndOffset(offset + 1)
        completedTxnOpt
    }

    private def append(stateManager: ProducerStateManager,
        producerId: Long,
        producerEpoch: Short,
        seq: Int,
        offset: Long,
        timestamp: Long = time.milliseconds(),
        isTransactional: Boolean = false,
        origin : AppendOrigin = AppendOrigin.CLIENT): Unit = {
        val producerAppendInfo = stateManager.prepareUpdate(producerId, origin)
        producerAppendInfo.appendDataBatch(producerEpoch, seq, seq, timestamp,
            new LogOffsetMetadata(offset), offset, isTransactional)
        stateManager.update(producerAppendInfo)
        stateManager.updateMapEndOffset(offset + 1)
    }

    private def append(stateManager: ProducerStateManager,
        producerId: Long,
        offset: Long,
        batch: RecordBatch,
        origin: AppendOrigin): Unit = {
        val producerAppendInfo = stateManager.prepareUpdate(producerId, origin)
        producerAppendInfo.append(batch, Optional.empty())
        stateManager.update(producerAppendInfo)
        stateManager.updateMapEndOffset(offset + 1)
    }

    private def currentSnapshotOffsets: Set[Long] = {
        snapshotsMap.keySet().asScala.toSet.map(Long2long)
    }

}
