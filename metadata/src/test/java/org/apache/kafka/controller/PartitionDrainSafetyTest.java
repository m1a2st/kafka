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
import org.apache.kafka.common.errors.StaleBrokerEpochException;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData.PartitionData;
import org.apache.kafka.common.message.DeletePartitionsRequestData.DeletePartitionsTopic;
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.metadata.RemovePartitionRecord;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.controller.ReplicationControlManagerTest.ReplicationControlTestContext;
import org.apache.kafka.metadata.PartitionRegistration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static org.apache.kafka.controller.ControllerRequestContextUtil.anonymousContextFor;
import static org.apache.kafka.controller.ControllerRequestContextUtil.anonymousContextWithMutationQuotaExceededFor;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PartitionDrainSafetyTest {
    private final ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
    private final Uuid topicId;

    PartitionDrainSafetyTest() {
        ctx.registerBrokers(0, 1);
        ctx.unfenceBrokers(0, 1);
        topicId = ctx.createTestTopic("foo", new int[][] {{0, 1}, {0, 1}}).topicId();
    }

    private PartitionDrainingRecord drain(long deadline) {
        return new PartitionDrainingRecord().setTopicId(topicId).setPartitionId(1).setDeadlineMs(deadline);
    }

    private PartitionData ready() {
        return ready(topicId, 1);
    }

    private PartitionData ready(Uuid id, int partitionId) {
        PartitionRegistration partition = ctx.replicationControl.getPartition(id, partitionId);
        return new PartitionData().setPartitionIndex(partitionId)
            .setLeaderEpoch(partition.leaderEpoch).setPartitionEpoch(partition.partitionEpoch)
            .setMetadataOffset(100);
    }

    /**
     * Send a confirmation from the given broker, apply the resulting records, and return the partition errors.
     */
    private List<Errors> confirm(int brokerId, Uuid id, List<PartitionData> partitions) {
        ConfirmPartitionDrainRequestData request = new ConfirmPartitionDrainRequestData()
            .setBrokerId(brokerId).setBrokerEpoch(ctx.currentBrokerEpoch(brokerId));
        request.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(id).setPartitions(partitions));
        var result = ctx.replicationControl.confirmPartitionDrain(request);
        ctx.replay(result.records());
        return result.response().topics().get(0).partitions().stream()
            .map(partition -> Errors.forCode(partition.errorCode())).toList();
    }

    private Errors confirm(PartitionData partition) {
        return confirm(ctx.replicationControl.getPartition(topicId, 1).leader, topicId, List.of(partition)).get(0);
    }

    private int removals() {
        return ctx.replicationControl.maybeRemoveExpiredDrainingPartitions().records().size();
    }

    @Test
    void testExpiredDrainWithoutLeaderConfirmationRemains() {
        ctx.replicationControl.replay(drain(1));
        assertEquals(0, removals());
    }

    @Test
    void testConfirmedLeaderAllowsRemovalOnlyAfterDeadline() {
        ctx.replicationControl.replay(drain(Long.MAX_VALUE));
        assertEquals(Errors.NONE, confirm(ready()));
        assertEquals(0, removals());
        // A new drain record replaces the whole drain state, including the confirmation.
        ctx.replicationControl.replay(drain(1));
        assertEquals(0, removals());
        assertEquals(Errors.NONE, confirm(ready()));
        assertEquals(1, removals());
    }

    @ParameterizedTest
    @ValueSource(strings = {"leaderEpoch", "partitionEpoch", "newerLeaderEpoch", "newerPartitionEpoch", "partitionId",
        "metadataOffset"})
    void testStaleOrMismatchedConfirmationIsRejected(String field) {
        ctx.replicationControl.replay(drain(1), 50L);
        PartitionData partition = ready();
        Errors expected = switch (field) {
            case "leaderEpoch" -> {
                partition.setLeaderEpoch(partition.leaderEpoch() - 1);
                yield Errors.FENCED_LEADER_EPOCH;
            }
            case "partitionEpoch" -> {
                partition.setPartitionEpoch(partition.partitionEpoch() - 1);
                yield Errors.INVALID_UPDATE_VERSION;
            }
            case "newerLeaderEpoch" -> {
                partition.setLeaderEpoch(partition.leaderEpoch() + 1);
                yield Errors.NOT_CONTROLLER;
            }
            case "newerPartitionEpoch" -> {
                partition.setPartitionEpoch(partition.partitionEpoch() + 1);
                yield Errors.NOT_CONTROLLER;
            }
            case "partitionId" -> {
                // Partition 0 has the same leader and epochs but is not draining.
                partition.setPartitionIndex(0);
                yield Errors.INVALID_REQUEST;
            }
            case "metadataOffset" -> {
                partition.setMetadataOffset(49);
                yield Errors.INVALID_UPDATE_VERSION;
            }
            default -> throw new AssertionError(field);
        };
        assertEquals(expected, confirm(partition));
        assertEquals(0, removals());
    }

    @Test
    void testUnknownTopicAndPartitionAreRejected() {
        ctx.replicationControl.replay(drain(1));
        int leader = ctx.replicationControl.getPartition(topicId, 1).leader;
        assertEquals(List.of(Errors.UNKNOWN_TOPIC_ID), confirm(leader, Uuid.randomUuid(), List.of(ready())));
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, confirm(ready().setPartitionIndex(7)));
        assertEquals(0, removals());
    }

    @Test
    void testStaleBrokerEpochIsRejected() {
        ctx.replicationControl.replay(drain(1));
        int leader = ctx.replicationControl.getPartition(topicId, 1).leader;
        ConfirmPartitionDrainRequestData request = new ConfirmPartitionDrainRequestData()
            .setBrokerId(leader).setBrokerEpoch(ctx.currentBrokerEpoch(leader) - 1);
        request.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(topicId)
            .setPartitions(List.of(ready())));
        assertThrows(StaleBrokerEpochException.class, () -> ctx.replicationControl.confirmPartitionDrain(request));
        assertEquals(0, removals());
    }

    @Test
    void testFollowerCannotConfirm() {
        ctx.replicationControl.replay(drain(1));
        int leader = ctx.replicationControl.getPartition(topicId, 1).leader;
        assertEquals(List.of(Errors.INVALID_REQUEST), confirm(1 - leader, topicId, List.of(ready())));
        assertEquals(0, removals());
    }

    @Test
    void testConfirmationIsDurableAndWrittenOnce() {
        ctx.replicationControl.replay(drain(1));
        ConfirmPartitionDrainRequestData request = new ConfirmPartitionDrainRequestData()
            .setBrokerId(0).setBrokerEpoch(ctx.currentBrokerEpoch(0));
        // The same partition twice in one request still yields a single record.
        request.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(topicId)
            .setPartitions(List.of(ready(), ready())));
        var result = ctx.replicationControl.confirmPartitionDrain(request);
        assertEquals(1, result.records().size());
        PartitionDrainingRecord record = (PartitionDrainingRecord) result.records().get(0).message();
        assertEquals(1, record.deadlineMs());
        assertFalse(record.force());
        assertEquals(ctx.replicationControl.getPartition(topicId, 1).partitionEpoch, record.confirmedPartitionEpoch());
        ctx.replay(result.records());
        assertEquals(1, removals());

        // Repeating an accepted confirmation succeeds without writing another record.
        assertTrue(ctx.replicationControl.confirmPartitionDrain(request).records().isEmpty());
        // The confirmation does not depend on the broker session or on controller soft state.
        ctx.time.sleep(2000);
        ctx.replicationControl.clearPartitionDrainBlockers();
        assertEquals(1, removals());
    }

    @Test
    void testLeaderChangeRequiresFreshConfirmation() {
        ctx.replicationControl.replay(drain(1));
        PartitionData beforeChange = ready();
        assertEquals(Errors.NONE, confirm(beforeChange));
        assertEquals(1, removals());
        ctx.replicationControl.replay(new PartitionChangeRecord().setTopicId(topicId).setPartitionId(1)
            .setLeader(1).setIsr(List.of(1)));
        assertEquals(0, removals());
        // The previous leader's confirmation cannot be replayed against the new epoch.
        assertEquals(List.of(Errors.FENCED_LEADER_EPOCH), confirm(0, topicId, List.of(beforeChange)));
        assertEquals(0, removals());
        assertEquals(Errors.NONE, confirm(ready()));
        assertEquals(1, removals());
    }

    @Test
    void testIsrChangeRequiresFreshConfirmation() {
        ctx.replicationControl.replay(drain(1));
        assertEquals(Errors.NONE, confirm(ready()));
        assertEquals(1, removals());
        ctx.replicationControl.replay(new PartitionChangeRecord().setTopicId(topicId).setPartitionId(1)
            .setIsr(List.of(0)));
        assertEquals(0, removals());
        assertEquals(Errors.NONE, confirm(ready()));
        assertEquals(1, removals());
    }

    @Test
    void testCancelAndRedrainRequireFreshConfirmation() {
        ctx.replicationControl.replay(drain(1));
        assertEquals(Errors.NONE, confirm(ready()));
        assertEquals(1, removals());
        ctx.replicationControl.replay(drain(-1));
        assertEquals(Errors.INVALID_REQUEST, confirm(ready()));
        ctx.replicationControl.replay(drain(1));
        assertEquals(0, removals());
        assertEquals(Errors.NONE, confirm(ready()));
        assertEquals(1, removals());
    }

    @Test
    void testExplicitForceBypassesReadinessButPreservesDeadline() {
        ctx.replicationControl.replay(drain(Long.MAX_VALUE).setForce(true));
        assertEquals(0, removals());
        ctx.replicationControl.replay(drain(1).setForce(true));
        assertEquals(1, removals());
        ctx.replicationControl.replay(drain(-1));
        ctx.replicationControl.replay(drain(1));
        assertEquals(0, removals());
    }

    @Test
    void testForceUpgradesBlockedDrainWithoutExtendingDeadline() {
        ctx.replicationControl.replay(drain(1));
        var result = ctx.replicationControl.deletePartitions(anonymousContextFor(ApiKeys.DELETE_PARTITIONS),
            List.of(new DeletePartitionsTopic().setName("foo").setCount(1).setForce(true)));
        assertEquals(Errors.NONE.code(), result.response().get(0).errorCode());
        assertEquals(1, result.records().size());
        PartitionDrainingRecord record = (PartitionDrainingRecord) result.records().get(0).message();
        assertTrue(record.force());
        assertEquals(1, record.deadlineMs());
        ctx.replay(result.records());
        assertEquals(1, removals());
    }

    @Test
    void testNormalRequestDefaultsToProtectedDrain() {
        var result = ctx.replicationControl.deletePartitions(anonymousContextFor(ApiKeys.DELETE_PARTITIONS),
            List.of(new DeletePartitionsTopic().setName("foo").setCount(1)));
        assertEquals(Errors.NONE.code(), result.response().get(0).errorCode());
        assertFalse(((PartitionDrainingRecord) result.records().get(0).message()).force());
    }

    @Test
    void testConfirmationMustHaveAppliedCurrentDrainRecord() {
        ctx.replicationControl.replay(drain(1), 101L);
        assertEquals(Errors.INVALID_UPDATE_VERSION, confirm(ready().setMetadataOffset(100)));
        assertEquals(0, removals());
        assertEquals(Errors.NONE, confirm(ready().setMetadataOffset(101)));
        assertEquals(1, removals());
        ctx.replicationControl.replay(drain(-1), 102L);
        ctx.replicationControl.replay(drain(1), 103L);
        // A delayed confirmation from the previous drain has matching epochs but the wrong metadata offset.
        assertEquals(Errors.INVALID_UPDATE_VERSION, confirm(ready().setMetadataOffset(101)));
        assertEquals(0, removals());
        assertEquals(Errors.NONE, confirm(ready().setMetadataOffset(103)));
        assertEquals(1, removals());
    }

    @Test
    void testConfirmationRecordKeepsTheStartingOffsetOfItsDrain() {
        ctx.replicationControl.replay(drain(1), 101L);
        ctx.replicationControl.replay(drain(1).setConfirmedPartitionEpoch(
            ctx.replicationControl.getPartition(topicId, 1).partitionEpoch), 200L);
        assertEquals(1, removals());
        ctx.replicationControl.replay(new PartitionChangeRecord().setTopicId(topicId).setPartitionId(1)
            .setIsr(List.of(0)));
        // The leader may still be evaluating with metadata older than the confirmation record itself.
        assertEquals(Errors.NONE, confirm(ready().setMetadataOffset(150)));
        assertEquals(1, removals());
    }

    @Test
    void testRejectedForceUpgradeDoesNotBypassProtection() {
        ctx.replicationControl.replay(drain(1));
        var result = ctx.replicationControl.deletePartitions(
            anonymousContextWithMutationQuotaExceededFor(ApiKeys.DELETE_PARTITIONS),
            List.of(new DeletePartitionsTopic().setName("foo").setCount(1).setForce(true)));
        assertEquals(Errors.THROTTLING_QUOTA_EXCEEDED.code(), result.response().get(0).errorCode());
        assertTrue(result.records().isEmpty());
        assertEquals(0, removals());
    }

    @Test
    void testRemovalWaitsForContinuousTailReadiness() {
        Uuid id = ctx.createTestTopic("bar", new int[][] {{0, 1}, {0, 1}, {0, 1}, {0, 1}}).topicId();
        ctx.replicationControl.replay(new PartitionDrainingRecord().setTopicId(id).setPartitionId(2).setDeadlineMs(1));
        ctx.replicationControl.replay(new PartitionDrainingRecord().setTopicId(id).setPartitionId(3).setDeadlineMs(1));
        assertEquals(List.of(Errors.NONE), confirm(0, id, List.of(ready(id, 2))));
        assertEquals(0, removals());
        assertEquals(List.of(Errors.NONE), confirm(0, id, List.of(ready(id, 3))));
        var result = ctx.replicationControl.maybeRemoveExpiredDrainingPartitions();
        assertEquals(List.of(3, 2), result.records().stream()
            .map(record -> ((RemovePartitionRecord) record.message()).partitionId()).toList());
        ctx.replay(result.records());
        assertNotNull(ctx.replicationControl.getPartition(id, 0));
        assertNotNull(ctx.replicationControl.getPartition(id, 1));
        assertNull(ctx.replicationControl.getPartition(id, 2));
        assertNull(ctx.replicationControl.getPartition(id, 3));
    }

    @Test
    void testForceUpgradeTargetsRetainedTailAfterPartialRemoval() {
        Uuid id = ctx.createTestTopic("bar", new int[][] {{0, 1}, {0, 1}, {0, 1}, {0, 1}}).topicId();
        ctx.replicationControl.replay(new PartitionDrainingRecord().setTopicId(id).setPartitionId(2).setDeadlineMs(1));
        ctx.replicationControl.replay(new PartitionDrainingRecord().setTopicId(id).setPartitionId(3).setDeadlineMs(1));
        ctx.replicationControl.replay(new RemovePartitionRecord().setTopicId(id).setPartitionId(2));
        var result = ctx.replicationControl.deletePartitions(anonymousContextFor(ApiKeys.DELETE_PARTITIONS),
            List.of(new DeletePartitionsTopic().setName("bar").setCount(2).setForce(true)));
        assertEquals(Errors.NONE.code(), result.response().get(0).errorCode());
        assertEquals(1, result.records().size());
        PartitionDrainingRecord record = (PartitionDrainingRecord) result.records().get(0).message();
        assertEquals(3, record.partitionId());
        assertEquals(1, record.deadlineMs());
        assertTrue(record.force());
        ctx.replay(result.records());
        var removals = ctx.replicationControl.maybeRemoveExpiredDrainingPartitions();
        assertEquals(1, removals.records().size());
        ctx.replay(removals.records());
        assertNotNull(ctx.replicationControl.getPartition(id, 0));
        assertNotNull(ctx.replicationControl.getPartition(id, 1));
        assertNull(ctx.replicationControl.getPartition(id, 2));
        assertNull(ctx.replicationControl.getPartition(id, 3));
    }


    @Test
    void testDeletionRejectsMissingRetainedPrefixWithoutRecords() {
        Uuid id = ctx.createTestTopic("bar", new int[][] {{0, 1}, {0, 1}, {0, 1}, {0, 1}}).topicId();
        ctx.replicationControl.replay(new RemovePartitionRecord().setTopicId(id).setPartitionId(1));
        var result = ctx.replicationControl.deletePartitions(anonymousContextFor(ApiKeys.DELETE_PARTITIONS),
            List.of(new DeletePartitionsTopic().setName("bar").setCount(2).setForce(true)));
        assertEquals(Errors.INVALID_DELETE_PARTITION_COUNT.code(), result.response().get(0).errorCode());
        assertTrue(result.records().isEmpty());
        assertEquals(0, removals());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testActiveOrUnexpiredTailBlocksLowerPartitionRemoval(boolean tailDraining) {
        Uuid id = ctx.createTestTopic("bar", new int[][] {{0, 1}, {0, 1}, {0, 1}, {0, 1}}).topicId();
        ctx.replicationControl.replay(new PartitionDrainingRecord().setTopicId(id).setPartitionId(2)
            .setDeadlineMs(1).setForce(true));
        if (tailDraining) {
            ctx.replicationControl.replay(new PartitionDrainingRecord().setTopicId(id).setPartitionId(3)
                .setDeadlineMs(Long.MAX_VALUE).setForce(true));
        }
        assertEquals(0, removals());
    }

    @Test
    void testBlockedTopicDoesNotPreventAnotherTopicRemoval() {
        ctx.replicationControl.replay(drain(1));
        Uuid id = ctx.createTestTopic("bar", new int[][] {{0, 1}, {0, 1}}).topicId();
        ctx.replicationControl.replay(new PartitionDrainingRecord().setTopicId(id).setPartitionId(1)
            .setDeadlineMs(1).setForce(true));
        var result = ctx.replicationControl.maybeRemoveExpiredDrainingPartitions();
        assertEquals(1, result.records().size());
        assertEquals(id, ((RemovePartitionRecord) result.records().get(0).message()).topicId());
    }

}
