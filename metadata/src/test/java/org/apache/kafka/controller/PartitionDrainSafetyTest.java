/*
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
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.StaleBrokerEpochException;
import org.apache.kafka.common.message.AlterPartitionRequestData.BrokerState;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData.PartitionData;
import org.apache.kafka.common.message.ConfirmPartitionDrainResponseData;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.metadata.LeaderRecoveryState;
import org.apache.kafka.metadata.PartitionDrain;
import org.apache.kafka.metadata.PartitionDrain.State;
import org.apache.kafka.server.common.TopicIdPartition;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The ConfirmPartitionDrain request: which confirmations and final offsets the controller accepts, what it
 * records for them, and what voids a confirmation. Removal depends on these, so every way of getting one past
 * the controller on the word of a broker that is not entitled to give it is tried here.
 */
@Timeout(60)
class PartitionDrainSafetyTest {
    private static final String NAME = "foo";

    private final PartitionDrainTestContext drains = new PartitionDrainTestContext();
    /**
     * A topic with three partitions on brokers 0 (the leader) and 1. Broker 2 hosts no replica.
     */
    private final Uuid topicId = drains.createTopic(NAME, 3, 0, 1);

    private List<BrokerState> isr(int... brokerIds) {
        return Arrays.stream(brokerIds).mapToObj(brokerId ->
            new BrokerState().setBrokerId(brokerId).setBrokerEpoch(drains.ctx.currentBrokerEpoch(brokerId))).toList();
    }

    /**
     * Send a report for partition 2 that must be rejected with the given error, and check that it changed nothing.
     */
    private void assertRejected(Errors expected, int brokerId, PartitionData report) {
        PartitionDrain before = drains.drain(topicId, 2);
        assertEquals(expected, drains.sendAs(brokerId, topicId, report));
        assertTrue(drains.lastRecords().isEmpty(), "A rejected report must not write records");
        assertEquals(before, drains.drain(topicId, 2));
    }

    // ---- confirmations that are accepted

    @Test
    void testConfirmationIsRecordedWithThePartitionEpoch() {
        drains.drainTo(NAME, topicId, 2, State.WRITES_FENCED);
        PartitionDrain fenced = drains.drain(topicId, 2);
        int partitionEpoch = drains.partition(topicId, 2).partitionEpoch;

        var result = drains.send(0, Map.of(topicId, List.of(drains.report(topicId, 2))));

        assertEquals(Errors.NONE.code(), result.response().errorCode());
        assertEquals(Errors.NONE.code(), result.response().topics().get(0).partitions().get(0).errorCode());
        assertFalse(result.isAtomic());
        assertEquals(1, result.records().size());
        assertEquals(0, result.records().get(0).version());
        // The record repeats the whole drain state and adds the confirmation.
        assertEquals(fenced.confirmed(partitionEpoch).toRecord(topicId, 2), result.records().get(0).message());
        assertEquals(fenced.confirmed(partitionEpoch), drains.drain(topicId, 2));
        assertEquals(State.CONFIRMED, drains.state(topicId, 2));
        // Nothing but the confirmation changes: the registration and its epoch stay as they are.
        assertEquals(partitionEpoch, drains.partition(topicId, 2).partitionEpoch);
        drains.assertImageMatchesController(topicId);
    }

    @Test
    void testConfirmationAtPartitionEpochZeroIsAConfirmation() {
        assertEquals(0, drains.partition(topicId, 2).partitionEpoch);
        drains.drainTo(NAME, topicId, 2, State.CONFIRMED);
        assertEquals(0, drains.drain(topicId, 2).confirmedPartitionEpoch());
        assertEquals(State.CONFIRMED, drains.state(topicId, 2));
    }

    @Test
    void testRepeatedConfirmationWritesNoFurtherRecord() {
        drains.drainTo(NAME, topicId, 2, State.WRITES_FENCED);
        assertEquals(Errors.NONE, drains.confirm(topicId, 2));
        assertEquals(1, drains.lastRecords().size());
        PartitionDrain confirmed = drains.drain(topicId, 2);

        // The leader repeats the confirmation until the controller's record reaches it.
        for (int i = 0; i < 3; i++) {
            assertEquals(Errors.NONE, drains.confirm(topicId, 2));
            assertTrue(drains.lastRecords().isEmpty());
        }
        assertEquals(confirmed, drains.drain(topicId, 2));
    }

    @Test
    void testConfirmationBeforeTheDeadlineIsKeptUntilTheDeadline() {
        drains.drainTo(NAME, topicId, 2, State.CONFIRMED);
        long deadline = drains.drain(topicId, 2).deadlineMs();
        assertTrue(drains.now() < deadline);
        assertEquals(List.of(), drains.advance());
        assertEquals(List.of(), drains.advanceAt(deadline - 1));
        assertEquals(List.of("seal 2"), drains.advanceAt(deadline));
    }

    @Test
    void testConfirmationDoesNotRequireTheMinimumInSyncReplicas() {
        drains.setTopicConfig(NAME, TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2");
        drains.drainTo(NAME, topicId, 2, State.WRITES_FENCED);
        drains.ctx.fenceBrokers(1);
        assertEquals(1, drains.partition(topicId, 2).isr.length);

        // With no open transaction and a fully replicated log, nothing in the partition waits for replication.
        assertEquals(Errors.NONE, drains.confirm(topicId, 2));
        assertEquals(State.CONFIRMED, drains.state(topicId, 2));
        assertEquals(List.of("seal 2"), drains.advanceAt(drains.drain(topicId, 2).deadlineMs()));
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 5L));
        assertNull(drains.partition(topicId, 2));
    }

    @Test
    void testConfirmationOfASealedPartitionIsAcknowledgedWithoutARecord() {
        drains.drainTo(NAME, topicId, 1, State.SEALED);
        PartitionDrain sealed = drains.drain(topicId, 1);
        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertTrue(drains.lastRecords().isEmpty());
        // Also after a leader change, when the recorded confirmation is from an earlier partition epoch.
        drains.ctx.fenceBrokers(0);
        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertTrue(drains.lastRecords().isEmpty());
        assertEquals(sealed, drains.drain(topicId, 1));
    }

    @Test
    void testConfirmationOfAPartitionWithAFinalOffsetIsAcknowledgedWithoutARecord() {
        drains.drainTo(NAME, topicId, 1, State.READY_FOR_REMOVAL);
        assertEquals(State.READY_FOR_REMOVAL, drains.state(topicId, 1));
        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertTrue(drains.lastRecords().isEmpty());
    }

    @Test
    void testConfirmationWithMetadataFarAheadIsAccepted() {
        drains.drainTo(NAME, topicId, 2, State.WRITES_FENCED);
        assertEquals(Errors.NONE, drains.sendAs(0, topicId, drains.report(topicId, 2).setMetadataOffset(Long.MAX_VALUE)));
        assertEquals(State.CONFIRMED, drains.state(topicId, 2));
    }

    // ---- confirmations and final offsets that are rejected

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testNothingIsAcceptedDuringTheWriteGracePeriod(boolean finalOffset) {
        drains.deletePartitions(NAME, 2);
        PartitionData report = drains.report(topicId, 2).setLogEndOffset(finalOffset ? 10L : -1L);
        // The broker evaluates a partition only after applying the record that fences its writes.
        assertRejected(Errors.INVALID_REQUEST, 0, report);
        assertEquals(State.WRITE_GRACE, drains.state(topicId, 2));
        // Not even at the planned fence time: the fence is the controller's record, not a time on a clock.
        drains.sleepUntil(drains.drain(topicId, 2).writeFenceMs() + 1);
        assertRejected(Errors.INVALID_REQUEST, 0, drains.report(topicId, 2).setLogEndOffset(finalOffset ? 10L : -1L));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPartitionThatIsNotDrainingIsRejected(boolean finalOffset) {
        drains.deletePartitions(NAME, 2);
        var result = drains.send(0, Map.of(topicId, List.of(drains.report(topicId, 1).setLogEndOffset(finalOffset ? 10L : -1L))));
        assertEquals(Errors.INVALID_REQUEST.code(), result.response().topics().get(0).partitions().get(0).errorCode());
        assertTrue(result.records().isEmpty());
        assertNull(drains.drain(topicId, 1));
    }

    static Stream<Arguments> invalidReports() {
        return Stream.of(
            Arguments.of("a follower", 1, Errors.INVALID_REQUEST, (Consumer<PartitionData>) report -> { }),
            Arguments.of("a broker without a replica", 2, Errors.INVALID_REQUEST, (Consumer<PartitionData>) report -> { }),
            Arguments.of("an older leader epoch", 0, Errors.FENCED_LEADER_EPOCH,
                (Consumer<PartitionData>) report -> report.setLeaderEpoch(report.leaderEpoch() - 1)),
            Arguments.of("a newer leader epoch", 0, Errors.NOT_CONTROLLER,
                (Consumer<PartitionData>) report -> report.setLeaderEpoch(report.leaderEpoch() + 1)),
            Arguments.of("an older partition epoch", 0, Errors.INVALID_UPDATE_VERSION,
                (Consumer<PartitionData>) report -> report.setPartitionEpoch(report.partitionEpoch() - 1)),
            Arguments.of("a newer partition epoch", 0, Errors.NOT_CONTROLLER,
                (Consumer<PartitionData>) report -> report.setPartitionEpoch(report.partitionEpoch() + 1)),
            Arguments.of("a newer partition epoch from a follower", 1, Errors.NOT_CONTROLLER,
                (Consumer<PartitionData>) report -> report.setPartitionEpoch(report.partitionEpoch() + 1)),
            Arguments.of("an older leader epoch from a follower", 1, Errors.FENCED_LEADER_EPOCH,
                (Consumer<PartitionData>) report -> report.setLeaderEpoch(report.leaderEpoch() - 1)),
            Arguments.of("an older partition epoch from a follower", 1, Errors.INVALID_REQUEST,
                (Consumer<PartitionData>) report -> report.setPartitionEpoch(report.partitionEpoch() - 1)),
            Arguments.of("a partition that the topic does not have", 0, Errors.UNKNOWN_TOPIC_OR_PARTITION,
                (Consumer<PartitionData>) report -> report.setPartitionIndex(9)),
            Arguments.of("metadata from before the drain", 0, Errors.INVALID_UPDATE_VERSION,
                (Consumer<PartitionData>) report -> report.setMetadataOffset(0L)),
            Arguments.of("no metadata at all", 0, Errors.INVALID_UPDATE_VERSION,
                (Consumer<PartitionData>) report -> report.setMetadataOffset(-1L)));
    }

    /**
     * A leader change and an ISR change first, so that the leader epoch and the partition epoch are above zero
     * and can be both too old and too new.
     */
    private void moveEpochs() {
        drains.ctx.fenceBrokers(0);
        drains.ctx.unfenceBrokers(0);
        drains.ctx.alterPartition(new TopicIdPartition(topicId, 2), 1, isr(1, 0), LeaderRecoveryState.RECOVERED);
        drains.ctx.fenceBrokers(1);
        drains.ctx.unfenceBrokers(1);
        drains.ctx.alterPartition(new TopicIdPartition(topicId, 2), 0, isr(0, 1), LeaderRecoveryState.RECOVERED);
        assertEquals(0, drains.partition(topicId, 2).leader);
        assertTrue(drains.partition(topicId, 2).leaderEpoch >= 2);
        assertTrue(drains.partition(topicId, 2).partitionEpoch >= 4);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidReports")
    void testInvalidConfirmationIsRejected(String ignored, int brokerId, Errors expected, Consumer<PartitionData> change) {
        moveEpochs();
        drains.drainTo(NAME, topicId, 2, State.WRITES_FENCED);
        PartitionData report = drains.report(topicId, 2);
        change.accept(report);

        PartitionDrain before = drains.drain(topicId, 2);
        var result = drains.send(brokerId, Map.of(topicId, List.of(report)));
        assertEquals(expected, Errors.forCode(result.response().topics().get(0).partitions().get(0).errorCode()));
        assertEquals(report.partitionIndex(), result.response().topics().get(0).partitions().get(0).partitionIndex());
        assertTrue(result.records().isEmpty());
        assertEquals(before, drains.drain(topicId, 2));
        // The deadline passes and the partition stays where it is.
        assertEquals(List.of(), drains.advanceAt(before.deadlineMs()));
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 2));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidReports")
    void testInvalidFinalOffsetIsRejected(String ignored, int brokerId, Errors expected, Consumer<PartitionData> change) {
        moveEpochs();
        drains.drainTo(NAME, topicId, 2, State.SEALED);
        PartitionData report = drains.report(topicId, 2).setLogEndOffset(100L);
        change.accept(report);

        PartitionDrain before = drains.drain(topicId, 2);
        var result = drains.send(brokerId, Map.of(topicId, List.of(report)));
        assertEquals(expected, Errors.forCode(result.response().topics().get(0).partitions().get(0).errorCode()));
        assertTrue(result.records().isEmpty());
        assertEquals(before, drains.drain(topicId, 2));
        assertEquals(State.SEALED, drains.state(topicId, 2));
        assertEquals(List.of(), drains.advance());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testUnknownTopicIsRejected(boolean finalOffset) {
        drains.drainTo(NAME, topicId, 2, finalOffset ? State.SEALED : State.WRITES_FENCED);
        Uuid unknownId = Uuid.randomUuid();
        var result = drains.send(0, Map.of(unknownId, List.of(drains.report(topicId, 2).setLogEndOffset(finalOffset ? 10L : -1L))));
        assertEquals(unknownId, result.response().topics().get(0).topicId());
        assertEquals(Errors.UNKNOWN_TOPIC_ID.code(), result.response().topics().get(0).partitions().get(0).errorCode());
        assertTrue(result.records().isEmpty());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testStaleBrokerEpochFailsTheWholeRequest(boolean finalOffset) {
        drains.drainTo(NAME, topicId, 2, finalOffset ? State.SEALED : State.WRITES_FENCED);
        PartitionDrain before = drains.drain(topicId, 2);
        ConfirmPartitionDrainRequestData request = drains.request(0,
            Map.of(topicId, List.of(drains.report(topicId, 2).setLogEndOffset(finalOffset ? 10L : -1L))));

        for (long brokerEpoch : new long[] {request.brokerEpoch() - 1, request.brokerEpoch() + 1, -1L}) {
            assertThrows(StaleBrokerEpochException.class,
                () -> drains.replication.confirmPartitionDrain(request.duplicate().setBrokerEpoch(brokerEpoch)));
        }
        assertEquals(before, drains.drain(topicId, 2));
        // The same request with the current broker epoch is accepted.
        assertEquals(Errors.NONE.code(), drains.replication.confirmPartitionDrain(request)
            .response().topics().get(0).partitions().get(0).errorCode());
    }

    @Test
    void testUnregisteredBrokerFailsTheWholeRequest() {
        drains.drainTo(NAME, topicId, 2, State.WRITES_FENCED);
        ConfirmPartitionDrainRequestData request = drains.request(0, Map.of(topicId, List.of(drains.report(topicId, 2))));
        assertThrows(StaleBrokerEpochException.class,
            () -> drains.replication.confirmPartitionDrain(request.setBrokerId(9)));
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 2));
    }

    @Test
    void testRemovedPartitionIsUnknown() {
        drains.drainTo(NAME, topicId, 2, State.SEALED);
        PartitionData last = drains.report(topicId, 2);
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 10L));
        assertNull(drains.partition(topicId, 2));
        // The response to the final offset was lost and the leader reports again.
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, drains.sendAs(0, topicId, last.duplicate().setLogEndOffset(10L)));
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, drains.sendAs(0, topicId, last));
        assertTrue(drains.lastRecords().isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = State.class, names = {"WRITE_GRACE", "WRITES_FENCED", "CONFIRMED"})
    void testFinalOffsetIsRejectedUnlessThePartitionIsSealed(State state) {
        drains.drainTo(NAME, topicId, 2, state);
        assertRejected(Errors.INVALID_REQUEST, 0, drains.report(topicId, 2).setLogEndOffset(10L));
        assertRejected(Errors.INVALID_REQUEST, 0, drains.report(topicId, 2).setLogEndOffset(0L));
        assertEquals(state, drains.state(topicId, 2));
        assertEquals(3, drains.retainedCount(topicId));
    }

    @Test
    void testFinalOffsetIsRejectedAfterTheDeadlineIfThePartitionIsNotSealed() {
        drains.drainTo(NAME, topicId, 2, State.CONFIRMED);
        drains.sleepUntil(drains.drain(topicId, 2).deadlineMs() + 1);
        // Everything is in place for the seal, but the periodic check has not recorded it.
        assertRejected(Errors.INVALID_REQUEST, 0, drains.report(topicId, 2).setLogEndOffset(10L));
        assertEquals(List.of("seal 2"), drains.advance());
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 10L));
    }

    // ---- the metadata offset

    @Test
    void testConfirmationMustCoverTheRecordThatFencedTheWrites() {
        drains.deletePartitions(NAME, 2);
        long offsetOfDrainRecord = drains.ctx.lastReplayedOffset();
        assertEquals(List.of("fence 2"), drains.advanceAt(drains.drain(topicId, 2).writeFenceMs()));
        long offsetOfFenceRecord = drains.ctx.lastReplayedOffset();
        assertTrue(offsetOfFenceRecord > offsetOfDrainRecord);

        // The leader evaluated the partition with metadata that held the drain but not yet the fence.
        assertRejected(Errors.INVALID_UPDATE_VERSION, 0, drains.report(topicId, 2).setMetadataOffset(offsetOfDrainRecord));
        assertRejected(Errors.INVALID_UPDATE_VERSION, 0, drains.report(topicId, 2).setMetadataOffset(offsetOfFenceRecord - 1));
        assertEquals(Errors.NONE, drains.sendAs(0, topicId, drains.report(topicId, 2).setMetadataOffset(offsetOfFenceRecord)));
        assertEquals(State.CONFIRMED, drains.state(topicId, 2));
    }

    @Test
    void testConfirmationOfAZeroGraceDrainMustCoverTheAcceptingRecord() {
        drains.setTopicConfig(NAME, TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0");
        long offsetBefore = drains.ctx.lastReplayedOffset();
        drains.deletePartitions(NAME, 2);
        long offsetOfDrainRecord = drains.ctx.lastReplayedOffset();
        assertEquals(offsetBefore + 1, offsetOfDrainRecord);

        assertRejected(Errors.INVALID_UPDATE_VERSION, 0, drains.report(topicId, 2).setMetadataOffset(offsetBefore));
        assertEquals(Errors.NONE, drains.sendAs(0, topicId, drains.report(topicId, 2).setMetadataOffset(offsetOfDrainRecord)));
    }

    @Test
    void testLaterDrainRecordsDoNotMoveTheRequiredOffset() {
        drains.deletePartitions(NAME, 2);
        drains.advanceAt(drains.drain(topicId, 2).writeFenceMs());
        long offsetOfFenceRecord = drains.ctx.lastReplayedOffset();
        // A leader change, a confirmation and its renewal all write records after the fence.
        assertEquals(Errors.NONE, drains.confirm(topicId, 2));
        drains.ctx.fenceBrokers(0);
        assertEquals(1, drains.partition(topicId, 2).leader);
        assertEquals(Errors.NONE, drains.confirm(topicId, 2));
        drains.ctx.unfenceBrokers(0);
        drains.ctx.alterPartition(new TopicIdPartition(topicId, 2), 1, isr(1, 0), LeaderRecoveryState.RECOVERED);

        // What the confirmation depends on is still the record that fenced the writes.
        assertEquals(Errors.NONE, drains.sendAs(1, topicId, drains.report(topicId, 2).setMetadataOffset(offsetOfFenceRecord)));
        assertEquals(State.CONFIRMED, drains.state(topicId, 2));
    }

    @Test
    void testFinalOffsetMustCoverTheRecordThatSealedThePartition() {
        drains.drainTo(NAME, topicId, 2, State.CONFIRMED);
        long offsetOfConfirmation = drains.ctx.lastReplayedOffset();
        assertEquals(List.of("seal 2"), drains.advanceAt(drains.drain(topicId, 2).deadlineMs()));
        long offsetOfSealRecord = drains.ctx.lastReplayedOffset();

        // The leader has not applied the seal, so an append could still follow the offset that it reports.
        assertRejected(Errors.INVALID_UPDATE_VERSION, 0,
            drains.report(topicId, 2).setMetadataOffset(offsetOfConfirmation).setLogEndOffset(10L));
        assertRejected(Errors.INVALID_UPDATE_VERSION, 0,
            drains.report(topicId, 2).setMetadataOffset(offsetOfSealRecord - 1).setLogEndOffset(10L));
        assertEquals(Errors.NONE, drains.sendAs(0, topicId,
            drains.report(topicId, 2).setMetadataOffset(offsetOfSealRecord).setLogEndOffset(10L)));
        assertNull(drains.partition(topicId, 2));
    }

    @Test
    void testFinalOffsetRecordDoesNotMoveTheRequiredOffset() {
        drains.drainTo(NAME, topicId, 1, State.CONFIRMED);
        drains.advanceAt(drains.drain(topicId, 2).deadlineMs());
        long offsetOfSealRecords = drains.ctx.lastReplayedOffset();
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 1, 10L));
        // The report for the other partition was evaluated before the final offset above was recorded.
        assertEquals(Errors.NONE, drains.sendAs(0, topicId,
            drains.report(topicId, 2).setMetadataOffset(offsetOfSealRecords).setLogEndOffset(20L)));
        assertEquals(1, drains.retainedCount(topicId));
    }

    // ---- what voids a confirmation

    @Test
    void testLeaderChangeVoidsTheConfirmation() {
        drains.drainTo(NAME, topicId, 2, State.CONFIRMED);
        PartitionData beforeFailover = drains.report(topicId, 2);

        drains.ctx.fenceBrokers(0);
        assertEquals(1, drains.partition(topicId, 2).leader);
        // The recorded confirmation is still there, but it was made at an earlier partition epoch.
        assertEquals(beforeFailover.partitionEpoch(), drains.drain(topicId, 2).confirmedPartitionEpoch());
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 2));
        assertEquals(List.of(), drains.advanceAt(drains.drain(topicId, 2).deadlineMs()));

        // The old leader cannot renew it, neither with what it knew nor after it has caught up as a follower.
        assertRejected(Errors.FENCED_LEADER_EPOCH, 0, beforeFailover);
        drains.ctx.unfenceBrokers(0);
        assertEquals(1, drains.partition(topicId, 2).leader);
        assertRejected(Errors.INVALID_REQUEST, 0, drains.report(topicId, 2));
        assertEquals(List.of(), drains.advance());

        assertEquals(Errors.NONE, drains.confirm(topicId, 2));
        assertEquals(List.of("confirm 2@" + drains.partition(topicId, 2).partitionEpoch), drains.lastRecordsDescribed());
        assertEquals(List.of("seal 2"), drains.advance());
    }

    @Test
    void testIsrShrinkAndExpansionEachVoidTheConfirmation() {
        drains.drainTo(NAME, topicId, 2, State.CONFIRMED);
        PartitionData beforeShrink = drains.report(topicId, 2);

        // The follower fails: the leader stays, but the in-sync replica set that it vouched for has changed.
        drains.ctx.fenceBrokers(1);
        assertEquals(0, drains.partition(topicId, 2).leader);
        assertTrue(drains.partition(topicId, 2).partitionEpoch > beforeShrink.partitionEpoch());
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 2));
        assertRejected(Errors.INVALID_UPDATE_VERSION, 0, beforeShrink);
        PartitionData beforeExpansion = drains.report(topicId, 2);
        assertEquals(Errors.NONE, drains.sendAs(0, topicId, beforeExpansion));
        assertEquals(State.CONFIRMED, drains.state(topicId, 2));

        // The follower catches up and the leader adds it back to the ISR before the deadline.
        drains.ctx.unfenceBrokers(1);
        drains.ctx.alterPartition(new TopicIdPartition(topicId, 2), 0, isr(0, 1), LeaderRecoveryState.RECOVERED);
        assertEquals(2, drains.partition(topicId, 2).isr.length);
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 2));
        assertEquals(List.of(), drains.advanceAt(drains.drain(topicId, 2).deadlineMs()));
        assertRejected(Errors.INVALID_UPDATE_VERSION, 0, beforeExpansion);

        assertEquals(Errors.NONE, drains.confirm(topicId, 2));
        assertEquals(List.of("seal 2"), drains.advance());
    }

    @Test
    void testEachRenewalIsRecordedOnce() {
        drains.drainTo(NAME, topicId, 2, State.CONFIRMED);
        int renewals = 0;
        for (int i = 0; i < 3; i++) {
            drains.ctx.fenceBrokers(1);
            assertEquals(Errors.NONE, drains.confirm(topicId, 2));
            renewals += drains.lastRecords().size();
            drains.ctx.unfenceBrokers(1);
            drains.ctx.alterPartition(new TopicIdPartition(topicId, 2), 0, isr(0, 1), LeaderRecoveryState.RECOVERED);
            assertEquals(Errors.NONE, drains.confirm(topicId, 2));
            renewals += drains.lastRecords().size();
            assertEquals(Errors.NONE, drains.confirm(topicId, 2));
            renewals += drains.lastRecords().size();
        }
        assertEquals(6, renewals);
        // The times of the drain never moved.
        assertEquals(drains.drain(topicId, 2).writeFenceMs() + PartitionDrainTestContext.TIMEOUT_MS, drains.drain(topicId, 2).deadlineMs());
    }

    @Test
    void testLeaderlessPartitionCannotBeConfirmedByAnyone() {
        drains.drainTo(NAME, topicId, 2, State.WRITES_FENCED);
        PartitionData beforeFailure = drains.report(topicId, 2);
        drains.ctx.fenceBrokers(0, 1);
        assertEquals(-1, drains.partition(topicId, 2).leader);

        assertRejected(Errors.FENCED_LEADER_EPOCH, 0, beforeFailure);
        // Nobody leads the partition, so nobody can vouch for it.
        for (int brokerId = 0; brokerId < 3; brokerId++) {
            assertRejected(Errors.INVALID_REQUEST, brokerId, drains.report(topicId, 2));
        }
        assertEquals(List.of(), drains.advanceAt(drains.drain(topicId, 2).deadlineMs()));
    }

    @Test
    void testNewDrainDiscardsTheConfirmationOfTheOneBefore() {
        drains.drainTo(NAME, topicId, 2, State.CONFIRMED);
        PartitionData duringFirstDrain = drains.report(topicId, 2);
        drains.reopen(NAME, 3);
        assertRejected(Errors.INVALID_REQUEST, 0, duringFirstDrain);

        // Reopening and draining again change neither the leader epoch nor the partition epoch.
        drains.deletePartitions(NAME, 2);
        assertEquals(duringFirstDrain.partitionEpoch(), drains.partition(topicId, 2).partitionEpoch);
        assertEquals(PartitionDrain.NO_CONFIRMATION, drains.drain(topicId, 2).confirmedPartitionEpoch());
        assertEquals(State.WRITE_GRACE, drains.state(topicId, 2));
        assertRejected(Errors.INVALID_REQUEST, 0, duringFirstDrain);

        drains.advanceAt(drains.drain(topicId, 2).writeFenceMs());
        // A confirmation that was evaluated during the first drain refers to metadata from before the new fence.
        assertRejected(Errors.INVALID_UPDATE_VERSION, 0, duringFirstDrain);
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 2));
        assertEquals(List.of(), drains.advanceAt(drains.drain(topicId, 2).deadlineMs()));
        assertEquals(Errors.NONE, drains.confirm(topicId, 2));
        assertEquals(List.of("seal 2"), drains.advance());
    }

    @Test
    void testNewDrainDiscardsTheSealOfTheOneBefore() {
        drains.drainTo(NAME, topicId, 2, State.SEALED);
        PartitionData duringFirstDrain = drains.report(topicId, 2).setLogEndOffset(10L);
        drains.reopen(NAME, 3);
        assertRejected(Errors.INVALID_REQUEST, 0, duringFirstDrain);

        drains.drainTo(NAME, topicId, 2, State.CONFIRMED);
        assertRejected(Errors.INVALID_REQUEST, 0, duringFirstDrain);
        drains.advanceAt(drains.drain(topicId, 2).deadlineMs());
        assertEquals(State.SEALED, drains.state(topicId, 2));
        // The offset was reported before the new seal: appends may have followed it while the partition was open.
        assertRejected(Errors.INVALID_UPDATE_VERSION, 0, duringFirstDrain);
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 25L));
        assertEquals(25L, drains.removed(topicId, 2).finalOffset());
    }

    @Test
    void testConfirmationOfARemovedPartitionCannotConfirmTheRecreatedOne() {
        drains.drainTo(NAME, topicId, 2, State.CONFIRMED);
        PartitionData removedPartition = drains.report(topicId, 2);
        assertEquals(List.of(2), drains.removeDrainingTail(topicId));
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, drains.sendAs(0, topicId, removedPartition));

        drains.createPartitions(NAME, 3, List.of(List.of(0, 1)));
        // The recreated partition starts again from partition epoch zero, but above the old leader epochs.
        assertEquals(removedPartition.partitionEpoch(), drains.partition(topicId, 2).partitionEpoch);
        assertRejected(Errors.FENCED_LEADER_EPOCH, 0, removedPartition);

        drains.drainTo(NAME, topicId, 2, State.WRITES_FENCED);
        assertRejected(Errors.FENCED_LEADER_EPOCH, 0, removedPartition);
        assertEquals(List.of(), drains.advanceAt(drains.drain(topicId, 2).deadlineMs()));
        assertEquals(Errors.NONE, drains.confirm(topicId, 2));
        assertEquals(List.of("seal 2"), drains.advance());
    }

    // ---- requests with several partitions

    @Test
    void testMixedRequestIsAnsweredPerPartition() {
        Uuid otherId = drains.createTopic("bar", 2, 0, 1);
        Uuid unknownId = Uuid.randomUuid();
        drains.drainTo(NAME, topicId, 1, State.WRITES_FENCED);
        drains.drainTo("bar", otherId, 1, State.SEALED);

        ConfirmPartitionDrainRequestData request = new ConfirmPartitionDrainRequestData()
            .setBrokerId(0).setBrokerEpoch(drains.ctx.currentBrokerEpoch(0));
        request.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(topicId).setPartitions(List.of(
            drains.report(topicId, 2),
            // Not draining.
            drains.report(topicId, 0),
            // Does not exist.
            drains.report(topicId, 2).setPartitionIndex(9),
            // A final offset for a partition that is not sealed.
            drains.report(topicId, 1).setLogEndOffset(5L))));
        request.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(unknownId).setPartitions(List.of(
            drains.report(topicId, 2))));
        request.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(otherId).setPartitions(List.of(
            drains.report(otherId, 1).setLogEndOffset(77L))));
        var result = drains.replication.confirmPartitionDrain(request);

        ConfirmPartitionDrainResponseData response = result.response();
        assertEquals(Errors.NONE.code(), response.errorCode());
        assertEquals(List.of(topicId, unknownId, otherId), response.topics().stream().map(topic -> topic.topicId()).toList());
        assertEquals(List.of(2, 0, 9, 1), response.topics().get(0).partitions().stream()
            .map(partition -> partition.partitionIndex()).toList());
        assertEquals(List.of(Errors.NONE, Errors.INVALID_REQUEST, Errors.UNKNOWN_TOPIC_OR_PARTITION, Errors.INVALID_REQUEST),
            response.topics().get(0).partitions().stream().map(partition -> Errors.forCode(partition.errorCode())).toList());
        assertEquals(List.of(Errors.UNKNOWN_TOPIC_ID), response.topics().get(1).partitions().stream()
            .map(partition -> Errors.forCode(partition.errorCode())).toList());
        assertEquals(List.of(Errors.NONE), response.topics().get(2).partitions().stream()
            .map(partition -> Errors.forCode(partition.errorCode())).toList());

        // Only what was accepted reaches the metadata log: one confirmation, and one final offset with its removal.
        assertEquals(List.of("confirm 2@0", "final 1@77", "remove 1@77"), PartitionDrainTestContext.describe(result.records()));
        assertEquals(topicId, ((PartitionDrainingRecord) result.records().get(0).message()).topicId());
        assertEquals(otherId, ((PartitionDrainingRecord) result.records().get(1).message()).topicId());
    }

    @Test
    void testPartitionNamedTwiceIsHandledOnce() {
        drains.drainTo(NAME, topicId, 2, State.WRITES_FENCED);
        var result = drains.send(0, Map.of(topicId, List.of(drains.report(topicId, 2), drains.report(topicId, 2))));
        assertEquals(List.of(Errors.NONE.code(), Errors.NONE.code()),
            result.response().topics().get(0).partitions().stream().map(partition -> partition.errorCode()).toList());
        assertEquals(1, result.records().size());
    }

    @Test
    void testFinalOffsetNamedTwiceIsRecordedOnce() {
        drains.drainTo(NAME, topicId, 2, State.SEALED);
        var result = drains.send(0, Map.of(topicId, List.of(
            drains.report(topicId, 2).setLogEndOffset(10L), drains.report(topicId, 2).setLogEndOffset(11L))));
        assertEquals(List.of("final 2@10", "remove 2@10"), PartitionDrainTestContext.describe(result.records()));
        assertEquals(10L, drains.removed(topicId, 2).finalOffset());
    }

    @Test
    void testConfirmationAndFinalOffsetInOneRequest() {
        drains.deletePartitions(NAME, 2);
        drains.takeTo(topicId, List.of(2), State.SEALED);
        drains.deletePartitions(NAME, 1);
        drains.advanceAt(drains.drain(topicId, 1).writeFenceMs());

        var result = drains.send(0, Map.of(topicId, List.of(
            drains.report(topicId, 1), drains.report(topicId, 2).setLogEndOffset(20L))));
        result.response().topics().get(0).partitions().forEach(partition -> assertEquals(Errors.NONE.code(), partition.errorCode()));
        // The higher partition is removed. The lower one is confirmed, and waits for its own deadline and seal.
        assertEquals(List.of("confirm 1@0", "final 2@20", "remove 2@20"), drains.lastRecordsDescribed());
        assertEquals(List.of(State.NOT_DRAINING, State.CONFIRMED), drains.states(topicId));
    }

    @Test
    void testEmptyRequestWritesNothing() {
        drains.drainTo(NAME, topicId, 2, State.WRITES_FENCED);
        var result = drains.send(0, Map.of());
        assertEquals(Errors.NONE.code(), result.response().errorCode());
        assertTrue(result.response().topics().isEmpty());
        assertTrue(result.records().isEmpty());

        var emptyTopic = drains.send(0, Map.of(topicId, List.of()));
        assertEquals(1, emptyTopic.response().topics().size());
        assertTrue(emptyTopic.response().topics().get(0).partitions().isEmpty());
        assertTrue(emptyTopic.records().isEmpty());
    }

    @Test
    void testOneRequestConfirmsPartitionsOfSeveralTopics() {
        Uuid otherId = drains.createTopic("bar", 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.WRITES_FENCED);
        drains.drainTo("bar", otherId, 1, State.WRITES_FENCED);
        var result = drains.send(0, Map.of(
            topicId, List.of(drains.report(topicId, 1), drains.report(topicId, 2)),
            otherId, List.of(drains.report(otherId, 1))));
        assertEquals(3, result.records().size());
        assertEquals(List.of(State.NOT_DRAINING, State.CONFIRMED, State.CONFIRMED), drains.states(topicId));
        assertEquals(List.of(State.NOT_DRAINING, State.CONFIRMED), drains.states(otherId));
    }
}
