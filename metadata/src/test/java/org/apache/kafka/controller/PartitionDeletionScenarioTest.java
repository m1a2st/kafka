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
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.StaleBrokerEpochException;
import org.apache.kafka.common.message.AlterPartitionRequestData.BrokerState;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData.PartitionData;
import org.apache.kafka.common.message.ConfirmPartitionDrainResponseData;
import org.apache.kafka.common.message.CreatePartitionsRequestData.CreatePartitionsTopic;
import org.apache.kafka.common.message.DeletePartitionsRequestData.DeletePartitionsTopic;
import org.apache.kafka.common.message.DeletePartitionsResponseData.DeletePartitionsTopicResult;
import org.apache.kafka.common.metadata.ConfigRecord;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RemovePartitionRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.controller.ReplicationControlManagerTest.ReplicationControlTestContext;
import org.apache.kafka.metadata.KafkaConfigSchema;
import org.apache.kafka.metadata.LeaderRecoveryState;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.common.TopicIdPartition;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.apache.kafka.controller.ControllerRequestContextUtil.anonymousContextFor;
import static org.apache.kafka.metadata.LeaderConstants.NO_LEADER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Walks partitions through whole lifecycles (active, draining, removed, recreated) using the controller's
 * request handlers, rather than by replaying hand-built records.
 */
@Timeout(60)
class PartitionDeletionScenarioTest {
    private static final String NAME = "foo";
    private static final long EXPIRED = 1L;

    private final ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();

    PartitionDeletionScenarioTest() {
        ctx.registerBrokers(0, 1, 2);
        ctx.unfenceBrokers(0, 1, 2);
    }

    private Uuid createTopic(String name, int numPartitions, int... replicas) {
        int[][] assignment = new int[numPartitions][];
        for (int i = 0; i < numPartitions; i++) {
            assignment[i] = replicas;
        }
        return ctx.createTestTopic(name, assignment).topicId();
    }

    private PartitionRegistration partition(Uuid topicId, int partitionId) {
        return ctx.replicationControl.getPartition(topicId, partitionId);
    }

    private ControllerResult<List<DeletePartitionsTopicResult>> deletePartitions(String name, int count, boolean force) {
        return ctx.replicationControl.deletePartitions(anonymousContextFor(ApiKeys.DELETE_PARTITIONS),
            List.of(new DeletePartitionsTopic().setName(name).setCount(count).setForce(force)));
    }

    private Errors deletePartitionsError(String name, int count, boolean force) {
        var result = deletePartitions(name, count, force);
        Errors error = Errors.forCode(result.response().get(0).errorCode());
        assertNotEquals(Errors.NONE, error);
        assertTrue(result.records().isEmpty(), "A rejected deletion must not write records");
        return error;
    }

    /**
     * Shrink the topic and apply the drain records. A deadline that the controller derived from the wall clock is
     * replaced by the given one; a deadline carried over from a drain that had already started is left alone.
     * Returns the drain records in the order that the controller produced them.
     */
    private List<PartitionDrainingRecord> shrink(String name, int count, boolean force, long deadlineMs) {
        long before = System.currentTimeMillis();
        var result = deletePartitions(name, count, force);
        long after = System.currentTimeMillis();
        assertEquals(Errors.NONE, Errors.forCode(result.response().get(0).errorCode()), result.response().get(0).errorMessage());
        List<PartitionDrainingRecord> records = new ArrayList<>();
        for (ApiMessageAndVersion record : result.records()) {
            PartitionDrainingRecord draining = (PartitionDrainingRecord) record.message();
            if (draining.deadlineMs() >= before + TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_DEFAULT &&
                    draining.deadlineMs() <= after + TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_DEFAULT) {
                draining.setDeadlineMs(deadlineMs);
            }
            records.add(draining);
        }
        ctx.replay(result.records());
        return records;
    }

    private List<PartitionDrainingRecord> shrink(String name, int count) {
        return shrink(name, count, false, EXPIRED);
    }

    /**
     * Grow the topic and apply the resulting records.
     */
    private List<ApiMessageAndVersion> grow(String name, int count) {
        var result = ctx.replicationControl.createPartitions(anonymousContextFor(ApiKeys.CREATE_PARTITIONS),
            List.of(new CreatePartitionsTopic().setName(name).setCount(count).setAssignments(null)));
        assertEquals(Errors.NONE, Errors.forCode(result.response().get(0).errorCode()),
            result.response().get(0).errorMessage());
        ctx.replay(result.records());
        return result.records();
    }

    private Errors growError(String name, int count) {
        var result = ctx.replicationControl.createPartitions(anonymousContextFor(ApiKeys.CREATE_PARTITIONS),
            List.of(new CreatePartitionsTopic().setName(name).setCount(count).setAssignments(null)));
        Errors error = Errors.forCode(result.response().get(0).errorCode());
        assertNotEquals(Errors.NONE, error);
        assertTrue(result.records().isEmpty(), "A rejected expansion must not write records");
        return error;
    }

    /**
     * What the current leader would report for the partition as it is now.
     */
    private PartitionData current(Uuid topicId, int partitionId) {
        PartitionRegistration partition = partition(topicId, partitionId);
        return new PartitionData().setPartitionIndex(partitionId).setLeaderEpoch(partition.leaderEpoch)
            .setPartitionEpoch(partition.partitionEpoch).setMetadataOffset(100L);
    }

    private ControllerResult<ConfirmPartitionDrainResponseData> sendConfirmation(
        int brokerId,
        Map<Uuid, List<PartitionData>> partitions
    ) {
        ConfirmPartitionDrainRequestData request = new ConfirmPartitionDrainRequestData()
            .setBrokerId(brokerId).setBrokerEpoch(ctx.currentBrokerEpoch(brokerId));
        partitions.forEach((topicId, topicPartitions) -> request.topics().add(
            new ConfirmPartitionDrainRequestData.TopicData().setTopicId(topicId).setPartitions(topicPartitions)));
        var result = ctx.replicationControl.confirmPartitionDrain(request);
        ctx.replay(result.records());
        return result;
    }

    private Errors confirmAs(int brokerId, Uuid topicId, PartitionData partition) {
        var result = sendConfirmation(brokerId, Map.of(topicId, List.of(partition)));
        return Errors.forCode(result.response().topics().get(0).partitions().get(0).errorCode());
    }

    /**
     * Confirm the partition from its current leader at its current epochs.
     */
    private Errors confirm(Uuid topicId, int partitionId) {
        return confirmAs(partition(topicId, partitionId).leader, topicId, current(topicId, partitionId));
    }

    /**
     * Run the controller's periodic removal once, apply it, and return the removed partition IDs in order.
     */
    private List<Integer> removeExpired() {
        var result = ctx.replicationControl.maybeRemoveExpiredDrainingPartitions();
        ctx.replay(result.records());
        return result.records().stream()
            .map(record -> ((RemovePartitionRecord) record.message()).partitionId()).toList();
    }

    @Test
    void testShrinkConfirmRemoveAndRecreateRepeatedly() {
        Uuid topicId = createTopic(NAME, 5, 0, 1);
        PartitionRegistration retained0 = partition(topicId, 0);
        PartitionRegistration retained1 = partition(topicId, 1);
        int previousStartLeaderEpoch = 0;
        for (int cycle = 0; cycle < 3; cycle++) {
            assertEquals(List.of(2, 3, 4), shrink(NAME, 2).stream().map(PartitionDrainingRecord::partitionId).toList());
            assertEquals(List.of(), removeExpired(), "Nothing is removed before its leader confirms");
            int[] removedLeaderEpochs = new int[5];
            for (int partitionId = 2; partitionId < 5; partitionId++) {
                removedLeaderEpochs[partitionId] = partition(topicId, partitionId).leaderEpoch;
                assertEquals(Errors.NONE, confirm(topicId, partitionId));
            }
            assertEquals(List.of(4, 3, 2), removeExpired());
            for (int partitionId = 2; partitionId < 5; partitionId++) {
                assertNull(partition(topicId, partitionId));
            }

            assertEquals(3, grow(NAME, 5).size());
            int startLeaderEpoch = partition(topicId, 2).startLeaderEpoch;
            assertTrue(startLeaderEpoch > previousStartLeaderEpoch);
            for (int partitionId = 2; partitionId < 5; partitionId++) {
                PartitionRegistration recreated = partition(topicId, partitionId);
                assertTrue(recreated.startLeaderEpoch > removedLeaderEpochs[partitionId]);
                assertEquals(startLeaderEpoch, recreated.startLeaderEpoch);
                assertEquals(startLeaderEpoch, recreated.leaderEpoch);
                assertEquals(0, recreated.partitionEpoch);
            }
            // The new incarnations are ordinary active partitions.
            assertEquals(List.of(), removeExpired());
            assertEquals(Errors.INVALID_REQUEST, confirm(topicId, 4));
            previousStartLeaderEpoch = startLeaderEpoch;
        }
        // The partitions that were never removed kept their identity throughout.
        assertEquals(retained0, partition(topicId, 0));
        assertEquals(retained1, partition(topicId, 1));
        assertEquals(0, partition(topicId, 0).startLeaderEpoch);
    }

    @Test
    void testConfirmationOfARemovedIncarnationCannotConfirmItsSuccessor() {
        Uuid topicId = createTopic(NAME, 3, 0, 1);
        shrink(NAME, 2);
        PartitionData firstIncarnation = current(topicId, 2);
        assertEquals(Errors.NONE, confirmAs(0, topicId, firstIncarnation));
        assertEquals(List.of(2), removeExpired());
        // A confirmation that arrives after the removal refers to nothing.
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, confirmAs(0, topicId, firstIncarnation));

        grow(NAME, 3);
        // The successor reuses the partition ID and starts again from partition epoch zero.
        assertEquals(firstIncarnation.partitionEpoch(), partition(topicId, 2).partitionEpoch);
        assertEquals(Errors.FENCED_LEADER_EPOCH, confirmAs(0, topicId, firstIncarnation));

        shrink(NAME, 2);
        assertEquals(Errors.FENCED_LEADER_EPOCH, confirmAs(0, topicId, firstIncarnation));
        assertEquals(List.of(), removeExpired());
        assertEquals(Errors.NONE, confirm(topicId, 2));
        assertEquals(List.of(2), removeExpired());
    }

    @Test
    void testTailIsRemovedWithoutWaitingForLowerPartitions() {
        Uuid topicId = createTopic(NAME, 4, 0, 1);
        shrink(NAME, 1);
        assertEquals(Errors.NONE, confirm(topicId, 3));
        assertEquals(List.of(3), removeExpired());
        // Partition 1 is ready, but partition 2 is now the tail and is not.
        assertEquals(Errors.NONE, confirm(topicId, 1));
        assertEquals(List.of(), removeExpired());
        assertEquals(Errors.NONE, confirm(topicId, 2));
        assertEquals(List.of(2, 1), removeExpired());
        assertNotNull(partition(topicId, 0));
    }

    @Test
    void testOnlyTheExpiredPartOfTheTailIsRemoved() {
        Uuid topicId = createTopic(NAME, 4, 0, 1);
        // Partition 3 has expired; partitions 1 and 2 are still within their drain timeout.
        shrink(NAME, 3, true, EXPIRED);
        shrink(NAME, 1, true, Long.MAX_VALUE);
        assertEquals(List.of(3), removeExpired());
        assertEquals(List.of(), removeExpired());
        assertNotNull(partition(topicId, 2));
    }

    @Test
    void testLeaderlessDrainWaitsForALeaderToReturnAndConfirm() {
        Uuid topicId = createTopic(NAME, 2, 1, 2);
        shrink(NAME, 1);
        PartitionData beforeFailure = current(topicId, 1);
        assertEquals(Errors.NONE, confirmAs(1, topicId, beforeFailure));

        ctx.fenceBrokers(1, 2);
        assertEquals(NO_LEADER, partition(topicId, 1).leader);
        assertEquals(List.of(), removeExpired(), "A confirmed drain must not outlive the leader that confirmed it");
        assertEquals(Errors.FENCED_LEADER_EPOCH, confirmAs(1, topicId, beforeFailure));
        // Nobody leads the partition, so nobody can vouch for it.
        assertEquals(Errors.INVALID_REQUEST, confirmAs(2, topicId, current(topicId, 1)));
        assertEquals(List.of(), removeExpired());

        ctx.unfenceBrokers(1, 2);
        assertNotEquals(NO_LEADER, partition(topicId, 1).leader);
        assertEquals(List.of(), removeExpired());
        assertEquals(Errors.NONE, confirm(topicId, 1));
        assertEquals(List.of(1), removeExpired());
    }

    @Test
    void testForcedDrainOfALeaderlessPartitionNeedsNoConfirmation() {
        Uuid topicId = createTopic(NAME, 2, 1, 2);
        shrink(NAME, 1);
        ctx.fenceBrokers(1, 2);
        assertEquals(List.of(), removeExpired());
        // The operator gives up on the lost replicas. The deadline of the original drain still applies.
        PartitionDrainingRecord upgrade = shrink(NAME, 1, true, EXPIRED).get(0);
        assertTrue(upgrade.force());
        assertEquals(List.of(1), removeExpired());
        assertNull(partition(topicId, 1));
    }

    @Test
    void testLeaderFailoverRequiresTheNewLeaderToConfirm() {
        Uuid topicId = createTopic(NAME, 2, 0, 1);
        shrink(NAME, 1);
        PartitionData beforeFailover = current(topicId, 1);
        assertEquals(Errors.NONE, confirmAs(0, topicId, beforeFailover));

        ctx.fenceBrokers(0);
        assertEquals(1, partition(topicId, 1).leader);
        assertEquals(List.of(), removeExpired());
        assertEquals(Errors.FENCED_LEADER_EPOCH, confirmAs(0, topicId, beforeFailover));

        // The old leader comes back as a follower: even with current epochs it cannot confirm.
        ctx.unfenceBrokers(0);
        assertEquals(1, partition(topicId, 1).leader);
        assertEquals(Errors.INVALID_REQUEST, confirmAs(0, topicId, current(topicId, 1)));
        assertEquals(List.of(), removeExpired());

        assertEquals(Errors.NONE, confirmAs(1, topicId, current(topicId, 1)));
        assertEquals(List.of(1), removeExpired());
    }

    @Test
    void testIsrShrinkAndExpansionEachVoidTheConfirmation() {
        Uuid topicId = createTopic(NAME, 2, 0, 1);
        shrink(NAME, 1);
        PartitionData beforeShrink = current(topicId, 1);
        assertEquals(Errors.NONE, confirmAs(0, topicId, beforeShrink));

        // The follower fails: the leader stays, but the in-sync replica set that it vouched for has changed.
        ctx.fenceBrokers(1);
        assertEquals(0, partition(topicId, 1).leader);
        assertTrue(partition(topicId, 1).partitionEpoch > beforeShrink.partitionEpoch());
        assertEquals(List.of(), removeExpired());
        assertNotEquals(Errors.NONE, confirmAs(0, topicId, beforeShrink));
        assertEquals(List.of(), removeExpired());
        PartitionData beforeExpansion = current(topicId, 1);
        assertEquals(Errors.NONE, confirmAs(0, topicId, beforeExpansion));

        // The follower catches up and the leader adds it back to the ISR before the removal runs.
        ctx.unfenceBrokers(1);
        ctx.alterPartition(new TopicIdPartition(topicId, 1), 0, List.of(
            new BrokerState().setBrokerId(0).setBrokerEpoch(ctx.currentBrokerEpoch(0)),
            new BrokerState().setBrokerId(1).setBrokerEpoch(ctx.currentBrokerEpoch(1))), LeaderRecoveryState.RECOVERED);
        assertEquals(2, partition(topicId, 1).isr.length);
        assertEquals(List.of(), removeExpired());
        assertEquals(Errors.INVALID_UPDATE_VERSION, confirmAs(0, topicId, beforeExpansion));
        assertEquals(Errors.NONE, confirm(topicId, 1));
        assertEquals(List.of(1), removeExpired());
    }

    @Test
    void testChangesToRetainedPartitionsDoNotVoidTheConfirmation() {
        Uuid topicId = createTopic(NAME, 2, 1, 2);
        Uuid otherId = createTopic("bar", 1, 0, 1);
        shrink(NAME, 1);
        assertEquals(Errors.NONE, confirm(topicId, 1));
        // Broker 0 hosts no replica of the draining partition.
        ctx.fenceBrokers(0);
        assertNotEquals(0, partition(otherId, 0).leader);
        assertEquals(List.of(1), removeExpired());
    }

    @Test
    void testTopicDeletionDiscardsItsDrains() {
        Uuid topicId = createTopic(NAME, 3, 0, 1);
        Uuid otherId = createTopic("bar", 2, 0, 1);
        shrink(NAME, 1);
        shrink("bar", 1);
        assertEquals(Errors.NONE, confirm(topicId, 2));
        PartitionData deleted = current(topicId, 1);

        ctx.deleteTopic(anonymousContextFor(ApiKeys.DELETE_TOPICS), topicId);
        // The periodic removal must cope with drains whose topic no longer exists.
        assertEquals(List.of(), removeExpired());
        assertEquals(Errors.UNKNOWN_TOPIC_ID, confirmAs(0, topicId, deleted));

        // A topic that reuses the name inherits neither the drains nor the leader epoch floor.
        Uuid recreatedId = createTopic(NAME, 3, 0, 1);
        assertNotEquals(topicId, recreatedId);
        assertEquals(List.of(), removeExpired());
        assertEquals(Errors.INVALID_REQUEST, confirm(recreatedId, 2));
        assertEquals(0, partition(recreatedId, 2).startLeaderEpoch);
        grow(NAME, 4);
        assertEquals(0, partition(recreatedId, 3).startLeaderEpoch);

        // The other topic's drain was not disturbed.
        assertEquals(Errors.NONE, confirm(otherId, 1));
        assertEquals(List.of(1), removeExpired());
        assertNull(partition(otherId, 1));
    }

    @Test
    void testMixedConfirmationRequestIsAnsweredPerPartition() {
        Uuid topicId = createTopic(NAME, 4, 0, 1);
        Uuid otherId = createTopic("bar", 2, 0, 1);
        Uuid unknownId = Uuid.randomUuid();
        shrink(NAME, 2);
        shrink("bar", 1);

        ConfirmPartitionDrainRequestData request = new ConfirmPartitionDrainRequestData()
            .setBrokerId(0).setBrokerEpoch(ctx.currentBrokerEpoch(0));
        request.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(topicId).setPartitions(List.of(
            current(topicId, 3),
            // Not draining.
            current(topicId, 1),
            // Does not exist.
            current(topicId, 3).setPartitionIndex(9),
            // Evaluated before an epoch change that this controller never made.
            current(topicId, 2).setPartitionEpoch(current(topicId, 2).partitionEpoch() - 1))));
        request.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(unknownId).setPartitions(List.of(
            current(topicId, 3))));
        request.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(otherId).setPartitions(List.of(
            current(otherId, 1))));
        var result = ctx.replicationControl.confirmPartitionDrain(request);

        ConfirmPartitionDrainResponseData response = result.response();
        assertEquals(Errors.NONE.code(), response.errorCode());
        assertEquals(List.of(topicId, unknownId, otherId), response.topics().stream().map(topic -> topic.topicId()).toList());
        assertEquals(List.of(3, 1, 9, 2), response.topics().get(0).partitions().stream()
            .map(partition -> partition.partitionIndex()).toList());
        assertEquals(List.of(Errors.NONE, Errors.INVALID_REQUEST, Errors.UNKNOWN_TOPIC_OR_PARTITION, Errors.INVALID_UPDATE_VERSION),
            response.topics().get(0).partitions().stream().map(partition -> Errors.forCode(partition.errorCode())).toList());
        assertEquals(List.of(Errors.UNKNOWN_TOPIC_ID), response.topics().get(1).partitions().stream()
            .map(partition -> Errors.forCode(partition.errorCode())).toList());
        assertEquals(List.of(Errors.NONE), response.topics().get(2).partitions().stream()
            .map(partition -> Errors.forCode(partition.errorCode())).toList());

        // Only the accepted confirmations reach the metadata log.
        assertEquals(List.of(new TopicIdPartition(topicId, 3), new TopicIdPartition(otherId, 1)),
            result.records().stream().map(record -> (PartitionDrainingRecord) record.message())
                .map(record -> new TopicIdPartition(record.topicId(), record.partitionId())).toList());
        ctx.replay(result.records());
        var removals = ctx.replicationControl.maybeRemoveExpiredDrainingPartitions();
        assertEquals(2, removals.records().size());
    }

    @Test
    void testEmptyConfirmationRequestWritesNothing() {
        createTopic(NAME, 2, 0, 1);
        shrink(NAME, 1);
        var result = sendConfirmation(0, Map.of());
        assertTrue(result.records().isEmpty());
        assertTrue(result.response().topics().isEmpty());
        assertEquals(Errors.NONE.code(), result.response().errorCode());
    }

    @Test
    void testConfirmationOfAForcedDrainKeepsItForced() {
        Uuid topicId = createTopic(NAME, 2, 0, 1);
        shrink(NAME, 1, true, Long.MAX_VALUE);
        // The leader evaluated the partition before it learned that the drain had been forced.
        var result = sendConfirmation(0, Map.of(topicId, List.of(current(topicId, 1))));
        assertEquals(1, result.records().size());
        PartitionDrainingRecord record = (PartitionDrainingRecord) result.records().get(0).message();
        assertTrue(record.force());
        assertEquals(Long.MAX_VALUE, record.deadlineMs());
        assertEquals(partition(topicId, 1).partitionEpoch, record.confirmedPartitionEpoch());
        assertEquals(List.of(), removeExpired(), "A confirmation must not shorten the drain timeout");
    }

    @Test
    void testForcingAConfirmedDrainSurvivesLaterLeaderChanges() {
        Uuid topicId = createTopic(NAME, 2, 0, 1);
        shrink(NAME, 1);
        assertEquals(Errors.NONE, confirm(topicId, 1));
        PartitionDrainingRecord upgrade = shrink(NAME, 1, true, EXPIRED).get(0);
        assertTrue(upgrade.force());
        assertEquals(-1, upgrade.confirmedPartitionEpoch());
        ctx.fenceBrokers(0, 1);
        assertEquals(NO_LEADER, partition(topicId, 1).leader);
        assertEquals(List.of(1), removeExpired());
    }

    @Test
    void testShrinkingFurtherWhileDraining() {
        Uuid topicId = createTopic(NAME, 5, 0, 1);
        shrink(NAME, 3, false, EXPIRED);
        // Without force, an overlapping deletion is refused as a whole.
        assertEquals(Errors.PARTITION_OPERATION_IN_PROGRESS, deletePartitionsError(NAME, 2, false));
        assertEquals(Errors.PARTITION_OPERATION_IN_PROGRESS, deletePartitionsError(NAME, 3, false));
        assertEquals(Errors.INVALID_DELETE_PARTITION_COUNT, deletePartitionsError(NAME, 5, false));
        assertEquals(Errors.INVALID_DELETE_PARTITION_COUNT, deletePartitionsError(NAME, 0, true));

        // With force, the partitions that were already draining keep their deadline and the new one gets its own.
        var result = deletePartitions(NAME, 2, true);
        long now = System.currentTimeMillis();
        List<PartitionDrainingRecord> records = result.records().stream()
            .map(record -> (PartitionDrainingRecord) record.message()).toList();
        assertEquals(List.of(2, 3, 4), records.stream().map(PartitionDrainingRecord::partitionId).toList());
        assertTrue(records.stream().allMatch(PartitionDrainingRecord::force));
        assertTrue(records.get(0).deadlineMs() >= now);
        assertEquals(EXPIRED, records.get(1).deadlineMs());
        assertEquals(EXPIRED, records.get(2).deadlineMs());
        ctx.replay(result.records());

        assertEquals(List.of(4, 3), removeExpired());
        assertNotNull(partition(topicId, 2));
        // Repeating the forced request changes nothing.
        assertTrue(deletePartitions(NAME, 2, true).records().isEmpty());
    }

    @Test
    void testExpansionRequestsAreValidatedAgainstTheActiveCount() {
        Uuid topicId = createTopic(NAME, 4, 0, 1);
        shrink(NAME, 3);
        assertEquals(Errors.NONE, confirm(topicId, 3));
        // Three partitions are active and four still exist.
        assertEquals(Errors.INVALID_PARTITIONS, growError(NAME, 3));
        assertEquals(Errors.INVALID_PARTITIONS, growError(NAME, 2));
        assertEquals(Errors.INVALID_DELETE_PARTITION_COUNT, deletePartitionsError(NAME, 4, false));
        // None of the rejected requests cancelled the drain.
        assertEquals(List.of(3), removeExpired());
    }

    @Test
    void testPartialReopenLeavesTheRestOfTheTailDraining() {
        Uuid topicId = createTopic(NAME, 5, 0, 1);
        shrink(NAME, 2);
        for (int partitionId = 2; partitionId < 5; partitionId++) {
            assertEquals(Errors.NONE, confirm(topicId, partitionId));
        }
        PartitionRegistration reopened = partition(topicId, 2);

        List<ApiMessageAndVersion> records = grow(NAME, 3);
        assertEquals(1, records.size());
        PartitionDrainingRecord cancellation = (PartitionDrainingRecord) records.get(0).message();
        assertEquals(2, cancellation.partitionId());
        assertEquals(-1L, cancellation.deadlineMs());

        // Partition 2 is active again with its data; partitions 3 and 4 remain confirmed and are removed.
        assertEquals(reopened, partition(topicId, 2));
        assertEquals(Errors.INVALID_REQUEST, confirm(topicId, 2));
        assertEquals(List.of(4, 3), removeExpired());

        // A later drain of the reopened partition does not inherit the earlier confirmation.
        shrink(NAME, 2);
        assertEquals(List.of(), removeExpired());
        assertEquals(Errors.NONE, confirm(topicId, 2));
        assertEquals(List.of(2), removeExpired());
    }

    @Test
    void testOneExpansionReopensRecreatesAndAllocates() {
        Uuid topicId = createTopic(NAME, 5, 0, 1);
        // Partition 4 expires and is removed while partitions 2 and 3 are still draining.
        shrink(NAME, 4, true, EXPIRED);
        shrink(NAME, 2, true, Long.MAX_VALUE);
        assertEquals(List.of(4), removeExpired());
        PartitionRegistration draining2 = partition(topicId, 2);
        PartitionRegistration draining3 = partition(topicId, 3);

        List<ApiMessageAndVersion> records = grow(NAME, 7);
        assertEquals(5, records.size());
        assertEquals(List.of(2, 3), records.stream()
            .filter(record -> record.message() instanceof PartitionDrainingRecord)
            .map(record -> (PartitionDrainingRecord) record.message())
            .peek(record -> assertEquals(-1L, record.deadlineMs()))
            .map(PartitionDrainingRecord::partitionId).toList());
        assertEquals(List.of(4, 5, 6), records.stream()
            .filter(record -> record.message() instanceof PartitionRecord)
            .map(record -> ((PartitionRecord) record.message()).partitionId()).toList());

        // Reopened partitions are the same incarnation, the removed ID is a new one, and new IDs are first ones.
        assertEquals(draining2, partition(topicId, 2));
        assertEquals(draining3, partition(topicId, 3));
        assertTrue(partition(topicId, 4).startLeaderEpoch > 0);
        assertEquals(0, partition(topicId, 5).startLeaderEpoch);
        assertEquals(0, partition(topicId, 6).startLeaderEpoch);
        assertEquals(List.of(), removeExpired());
        assertEquals(Errors.INVALID_PARTITIONS, growError(NAME, 7));
    }

    @Test
    void testRemovalBatchIsBoundedAndContinuesFromTheTail() {
        Uuid topicId = Uuid.randomUuid();
        int numPartitions = ReplicationControlManager.MAX_PARTITIONS_PER_BATCH + 2;
        ctx.replicationControl.replay(new TopicRecord().setName("large").setTopicId(topicId));
        for (int partitionId = 0; partitionId < numPartitions; partitionId++) {
            ctx.replicationControl.replay(new PartitionRecord().setTopicId(topicId).setPartitionId(partitionId)
                .setReplicas(List.of(0)).setIsr(List.of(0)).setLeader(0));
            if (partitionId > 0) {
                ctx.replicationControl.replay(new PartitionDrainingRecord().setTopicId(topicId)
                    .setPartitionId(partitionId).setDeadlineMs(EXPIRED).setForce(true));
            }
        }

        var first = ctx.replicationControl.maybeRemoveExpiredDrainingPartitions();
        assertEquals(ReplicationControlManager.MAX_PARTITIONS_PER_BATCH, first.records().size());
        assertTrue(first.response(), "A full batch asks to be run again immediately");
        assertEquals(numPartitions - 1, ((RemovePartitionRecord) first.records().get(0).message()).partitionId());
        assertEquals(2, ((RemovePartitionRecord) first.records().get(first.records().size() - 1).message()).partitionId());
        ctx.replay(first.records());

        var second = ctx.replicationControl.maybeRemoveExpiredDrainingPartitions();
        assertEquals(1, second.records().size());
        assertFalse(second.response());
        assertEquals(1, ((RemovePartitionRecord) second.records().get(0).message()).partitionId());
        ctx.replay(second.records());
        assertNotNull(partition(topicId, 0));
        assertNull(partition(topicId, 1));
    }

    @Test
    void testUncommittedDrainStateIsRolledBack() {
        Uuid topicId = createTopic(NAME, 2, 0, 1);
        ctx.snapshotRegistry.idempotentCreateSnapshot(1000L);
        shrink(NAME, 1);
        ctx.snapshotRegistry.idempotentCreateSnapshot(2000L);
        assertEquals(Errors.NONE, confirm(topicId, 1));
        ctx.snapshotRegistry.idempotentCreateSnapshot(3000L);
        grow(NAME, 2);
        assertEquals(Errors.INVALID_REQUEST, confirm(topicId, 1));

        // The cancellation was never committed: the drain and its confirmation are back.
        ctx.snapshotRegistry.revertToSnapshot(3000L);
        assertEquals(1, ctx.replicationControl.maybeRemoveExpiredDrainingPartitions().records().size());

        // Nor was the confirmation: the drain is back to waiting for one.
        ctx.snapshotRegistry.revertToSnapshot(2000L);
        assertEquals(List.of(), removeExpired());

        // Nor was the drain itself.
        ctx.snapshotRegistry.revertToSnapshot(1000L);
        assertEquals(Errors.INVALID_REQUEST, confirm(topicId, 1));
        assertEquals(List.of(), removeExpired());
        assertNotNull(partition(topicId, 1));
    }

    @Test
    void testRemovedPartitionIsRestoredWhenItsRemovalIsRolledBack() {
        Uuid topicId = createTopic(NAME, 3, 0, 1);
        shrink(NAME, 2);
        assertEquals(Errors.NONE, confirm(topicId, 2));
        PartitionRegistration draining = partition(topicId, 2);
        ctx.snapshotRegistry.idempotentCreateSnapshot(1000L);
        assertEquals(List.of(2), removeExpired());
        grow(NAME, 3);
        assertTrue(partition(topicId, 2).startLeaderEpoch > 0);

        ctx.snapshotRegistry.revertToSnapshot(1000L);
        // The original incarnation is draining and confirmed again, and removing it again yields the same floor.
        assertEquals(draining, partition(topicId, 2));
        assertEquals(List.of(2), removeExpired());
        grow(NAME, 3);
        assertEquals(draining.leaderEpoch + 1, partition(topicId, 2).startLeaderEpoch);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDrainTimeoutIsReadWhenTheDrainStarts(boolean force) {
        ConfigDef topicConfigs = new ConfigDef().define(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG,
            ConfigDef.Type.LONG, TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_DEFAULT, ConfigDef.Range.atLeast(0),
            ConfigDef.Importance.MEDIUM, "");
        ConfigurationControlManager configurations = new ConfigurationControlManager.Builder()
            .setSnapshotRegistry(ctx.snapshotRegistry).setFeatureControl(ctx.featureControl)
            .setKafkaConfigSchema(new KafkaConfigSchema(Map.of(ConfigResource.Type.TOPIC, topicConfigs), Map.of())).build();
        ReplicationControlManager replication = new ReplicationControlManager.Builder()
            .setSnapshotRegistry(ctx.snapshotRegistry).setConfigurationControl(configurations)
            .setClusterControl(ctx.clusterControl).setFeatureControl(ctx.featureControl).build();
        Uuid topicId = Uuid.randomUuid();
        replication.replay(new TopicRecord().setName(NAME).setTopicId(topicId));
        for (int partitionId = 0; partitionId < 4; partitionId++) {
            replication.replay(new PartitionRecord().setTopicId(topicId).setPartitionId(partitionId)
                .setReplicas(List.of(0)).setIsr(List.of(0)).setLeader(0));
        }
        ConfigRecord timeout = new ConfigRecord().setResourceType(ConfigResource.Type.TOPIC.id())
            .setResourceName(NAME).setName(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG);

        // A zero timeout expires at once, but a normal drain still waits for its leader.
        configurations.replay(timeout.duplicate().setValue("0"));
        long before = System.currentTimeMillis();
        var result = replication.deletePartitions(anonymousContextFor(ApiKeys.DELETE_PARTITIONS),
            List.of(new DeletePartitionsTopic().setName(NAME).setCount(3).setForce(force)));
        long after = System.currentTimeMillis();
        PartitionDrainingRecord first = (PartitionDrainingRecord) result.records().get(0).message();
        assertTrue(first.deadlineMs() >= before && first.deadlineMs() <= after);
        replication.replay(first);
        assertEquals(force ? 1 : 0, replication.maybeRemoveExpiredDrainingPartitions().records().size());

        // Raising the timeout afterwards affects new drains, not the one that already started.
        configurations.replay(timeout.duplicate().setValue("3600000"));
        before = System.currentTimeMillis();
        result = replication.deletePartitions(anonymousContextFor(ApiKeys.DELETE_PARTITIONS),
            List.of(new DeletePartitionsTopic().setName(NAME).setCount(2).setForce(true)));
        List<PartitionDrainingRecord> records = result.records().stream()
            .map(record -> (PartitionDrainingRecord) record.message()).toList();
        if (force) {
            assertEquals(List.of(2), records.stream().map(PartitionDrainingRecord::partitionId).toList());
        } else {
            assertEquals(List.of(2, 3), records.stream().map(PartitionDrainingRecord::partitionId).toList());
            assertEquals(first.deadlineMs(), records.get(1).deadlineMs());
        }
        assertTrue(records.get(0).deadlineMs() >= before + 3600000L);
    }

    @Test
    void testConfirmationFromAnUnregisteredBrokerIsRejected() {
        Uuid topicId = createTopic(NAME, 2, 0, 1);
        shrink(NAME, 1);
        ConfirmPartitionDrainRequestData request = new ConfirmPartitionDrainRequestData().setBrokerId(9).setBrokerEpoch(1L);
        request.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(topicId)
            .setPartitions(List.of(current(topicId, 1))));
        assertThrows(StaleBrokerEpochException.class, () -> ctx.replicationControl.confirmPartitionDrain(request));
        assertEquals(List.of(), removeExpired());
    }
}
