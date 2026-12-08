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

import org.apache.kafka.common.ElectionType;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.message.AlterPartitionReassignmentsRequestData;
import org.apache.kafka.common.message.AlterPartitionReassignmentsRequestData.ReassignablePartition;
import org.apache.kafka.common.message.AlterPartitionReassignmentsRequestData.ReassignableTopic;
import org.apache.kafka.common.message.AlterPartitionRequestData.BrokerState;
import org.apache.kafka.common.message.ElectLeadersRequestData;
import org.apache.kafka.common.message.ElectLeadersRequestData.TopicPartitions;
import org.apache.kafka.common.message.ListPartitionReassignmentsResponseData;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.metadata.RemovePartitionRecord;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.metadata.LeaderRecoveryState;
import org.apache.kafka.metadata.PartitionDrain;
import org.apache.kafka.metadata.PartitionDrain.State;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.RemovedPartition;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.common.TopicIdPartition;
import org.apache.kafka.timeline.SnapshotRegistry;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.apache.kafka.controller.ControllerRequestContextUtil.anonymousContextFor;
import static org.apache.kafka.controller.PartitionDrainTestContext.GRACE_MS;
import static org.apache.kafka.controller.PartitionDrainTestContext.TIMEOUT_MS;
import static org.apache.kafka.controller.PartitionDrainTestContext.finalOffsetOf;
import static org.apache.kafka.metadata.LeaderConstants.NO_LEADER;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Walks partitions through whole lifecycles (active, write grace period, writes fenced, sealed, removed,
 * recreated) using the controller's request handlers and its periodic check, with a clock that the test moves.
 */
@Timeout(60)
class PartitionDeletionScenarioTest {
    private static final String NAME = "foo";

    private final PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder().setBrokers(0, 1, 2, 3).build();

    private List<State> states(State... states) {
        return List.of(states);
    }

    private void reassign(String name, int partitionId, List<Integer> replicas) {
        var result = drains.replication.alterPartitionReassignments(
            new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                new ReassignableTopic().setName(name).setPartitions(List.of(
                    new ReassignablePartition().setPartitionIndex(partitionId).setReplicas(replicas))))));
        assertEquals(Errors.NONE.code(), result.response().errorCode());
        assertEquals(Errors.NONE.code(), result.response().responses().get(0).partitions().get(0).errorCode(),
            result.response().responses().get(0).partitions().get(0).errorMessage());
        drains.replay(result.records());
    }

    private List<Integer> listedReassignments() {
        ListPartitionReassignmentsResponseData response =
            drains.replication.listPartitionReassignments(null, SnapshotRegistry.LATEST_EPOCH);
        List<Integer> ids = new ArrayList<>();
        response.topics().forEach(topic -> topic.partitions().forEach(partition -> ids.add(partition.partitionIndex())));
        return ids;
    }

    private void electLeader(ElectionType type, String name, int partitionId) {
        ElectLeadersRequestData request = new ElectLeadersRequestData().setElectionType(type.value);
        request.topicPartitions().add(new TopicPartitions().setTopic(name).setPartitions(List.of(partitionId)));
        var result = drains.replication.electLeaders(request);
        assertEquals(Errors.NONE.code(), result.response().errorCode());
        assertEquals(Errors.NONE.code(),
            result.response().replicaElectionResults().get(0).partitionResult().get(0).errorCode(),
            result.response().replicaElectionResults().get(0).partitionResult().get(0).errorMessage());
        drains.replay(result.records());
    }

    // ---- the whole lifecycle

    @Test
    void testFullLifecycleOfATail() {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        PartitionRegistration retained0 = drains.partition(topicId, 0);
        PartitionRegistration retained1 = drains.partition(topicId, 1);
        long accepted = drains.now();

        // ACTIVE -> write grace period.
        assertEquals(List.of(2, 3, 4), drains.deletePartitions(NAME, 2).stream().map(PartitionDrainingRecord::partitionId).toList());
        assertEquals(states(State.NOT_DRAINING, State.NOT_DRAINING, State.WRITE_GRACE, State.WRITE_GRACE, State.WRITE_GRACE),
            drains.states(topicId));
        assertEquals(List.of(), drains.advanceAt(accepted + GRACE_MS - 1));

        // Write grace period -> writes fenced, on the periodic check.
        assertEquals(List.of("fence 2", "fence 3", "fence 4"), drains.advanceAt(accepted + GRACE_MS));
        assertEquals(states(State.NOT_DRAINING, State.NOT_DRAINING, State.WRITES_FENCED, State.WRITES_FENCED, State.WRITES_FENCED),
            drains.states(topicId));
        assertEquals(accepted + GRACE_MS + TIMEOUT_MS, drains.drain(topicId, 4).deadlineMs());

        // The leaders confirm that the partitions are safe to remove.
        for (int id = 2; id < 5; id++) {
            assertEquals(Errors.NONE, drains.confirm(topicId, id));
        }
        assertEquals(states(State.NOT_DRAINING, State.NOT_DRAINING, State.CONFIRMED, State.CONFIRMED, State.CONFIRMED),
            drains.states(topicId));
        // Confirmed, but the drain interval is not over.
        assertEquals(List.of(), drains.advanceAt(accepted + GRACE_MS + TIMEOUT_MS - 1));
        assertEquals(0, drains.replication.numPendingDrainRemovals());

        // Writes fenced -> sealed, on the periodic check at the deadline, from the highest ID down.
        assertEquals(List.of("seal 4", "seal 3", "seal 2"), drains.advanceAt(accepted + GRACE_MS + TIMEOUT_MS));
        assertEquals(states(State.NOT_DRAINING, State.NOT_DRAINING, State.SEALED, State.SEALED, State.SEALED),
            drains.states(topicId));
        assertEquals(3, drains.replication.numPendingDrainRemovals());
        assertEquals(List.of(), drains.advance());

        // Sealed -> removed, as soon as the leader reports its final offset.
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 4, 400L));
        assertEquals(List.of("final 4@400", "remove 4@400"), drains.lastRecordsDescribed());
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 3, 300L));
        assertEquals(List.of("final 3@300", "remove 3@300"), drains.lastRecordsDescribed());
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 0L));
        assertEquals(List.of("final 2@0", "remove 2@0"), drains.lastRecordsDescribed());

        assertEquals(states(State.NOT_DRAINING, State.NOT_DRAINING), drains.states(topicId));
        assertEquals(retained0, drains.partition(topicId, 0));
        assertEquals(retained1, drains.partition(topicId, 1));
        assertEquals(new RemovedPartition(400L, 0), drains.removed(topicId, 4));
        assertEquals(new RemovedPartition(300L, 0), drains.removed(topicId, 3));
        assertEquals(new RemovedPartition(0L, 0), drains.removed(topicId, 2));
        assertEquals(0, drains.replication.numPendingDrainRemovals());
        assertEquals(List.of(), drains.advance());
        drains.assertImageMatchesController(topicId);
    }

    @Test
    void testLifecycleWithZeroGraceAndZeroTimeoutStillNeedsEveryStep() {
        Uuid topicId = drains.createImmediateTopic(NAME, 3, 0, 1);
        drains.deletePartitions(NAME, 2);
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 2));
        // The deadline has passed at once, but elapsed time alone removes nothing.
        assertEquals(1, drains.replication.numPendingDrainRemovals());
        assertEquals(List.of(), drains.advance());
        assertEquals(Errors.NONE, drains.confirm(topicId, 2));
        // The seal follows the confirmation on the next periodic check, not immediately.
        assertEquals(State.CONFIRMED, drains.state(topicId, 2));
        assertEquals(List.of("seal 2"), drains.advance());
        assertEquals(List.of(), drains.advance());
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 7L));
        assertNull(drains.partition(topicId, 2));
        assertEquals(new RemovedPartition(7L, 0), drains.removed(topicId, 2));
    }

    // ---- the write fence

    @Test
    void testWriteFenceIsRecordedAtOrAfterTheFenceTime() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        long accepted = drains.now();
        drains.deletePartitions(NAME, 1);
        PartitionDrain planned = drains.drain(topicId, 2);

        assertEquals(List.of(), drains.advance());
        assertEquals(List.of(), drains.advanceAt(accepted + GRACE_MS - 1));
        assertFalse(drains.drain(topicId, 2).writesFenced());

        assertEquals(List.of("fence 1", "fence 2"), drains.advanceAt(accepted + GRACE_MS));
        PartitionDrain fenced = drains.drain(topicId, 2);
        assertTrue(fenced.writesFenced());
        // Recorded on time: both times are the planned ones.
        assertEquals(planned.writeFenceMs(), fenced.writeFenceMs());
        assertEquals(planned.deadlineMs(), fenced.deadlineMs());
        assertEquals(PartitionDrain.NO_CONFIRMATION, fenced.confirmedPartitionEpoch());
        assertFalse(fenced.sealed());
        // The fence is recorded once.
        assertEquals(List.of(), drains.advance());
        assertEquals(List.of(), drains.advanceAt(accepted + GRACE_MS + 1000));
    }

    @ParameterizedTest
    @ValueSource(longs = {1L, 29_999L, 30_000L, 7_200_000L})
    void testLateWriteFenceMovesTheDeadlineByTheDelay(long delayMs) {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        long accepted = drains.now();
        drains.deletePartitions(NAME, 1);

        // The controller was unavailable, or between two periodic checks, when the grace period ended.
        assertEquals(List.of("fence 1"), drains.advanceAt(accepted + GRACE_MS + delayMs));
        PartitionDrain fenced = drains.drain(topicId, 1);
        assertEquals(accepted + GRACE_MS + delayMs, fenced.writeFenceMs());
        assertEquals(accepted + GRACE_MS + delayMs + TIMEOUT_MS, fenced.deadlineMs());
        // The full drain interval follows the fence.
        assertEquals(TIMEOUT_MS, fenced.deadlineMs() - fenced.writeFenceMs());

        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertEquals(List.of(), drains.advanceAt(accepted + GRACE_MS + TIMEOUT_MS + delayMs - 1));
        assertEquals(List.of("seal 1"), drains.advanceAt(accepted + GRACE_MS + TIMEOUT_MS + delayMs));
    }

    @Test
    void testLateWriteFenceOfAZeroTimeoutDrainStillWaitsForTheNextCheckToSeal() {
        Uuid topicId = drains.createTopic(NAME, 2, Map.of(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0"), 0, 1);
        long accepted = drains.now();
        drains.deletePartitions(NAME, 1);
        // The deadline is reached by the same check that fences the writes, and that check does not seal.
        assertEquals(List.of("fence 1"), drains.advanceAt(accepted + GRACE_MS + 5000));
        assertEquals(drains.now(), drains.drain(topicId, 1).deadlineMs());
        assertEquals(List.of(), drains.advance());
        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertEquals(List.of("seal 1"), drains.advance());
    }

    @Test
    void testPartitionsOfAnExtendedDrainAreFencedAtTheirOwnTimes() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1);
        long first = drains.now();
        drains.deletePartitions(NAME, 3);
        drains.time.sleep(200_000);
        long second = drains.now();
        drains.deletePartitions(NAME, 1);

        assertEquals(List.of("fence 3"), drains.advanceAt(first + GRACE_MS));
        assertEquals(states(State.NOT_DRAINING, State.WRITE_GRACE, State.WRITE_GRACE, State.WRITES_FENCED), drains.states(topicId));
        assertEquals(List.of(), drains.advanceAt(second + GRACE_MS - 1));
        assertEquals(List.of("fence 1", "fence 2"), drains.advanceAt(second + GRACE_MS));
        assertEquals(first + GRACE_MS + TIMEOUT_MS, drains.drain(topicId, 3).deadlineMs());
        assertEquals(second + GRACE_MS + TIMEOUT_MS, drains.drain(topicId, 2).deadlineMs());
    }

    @Test
    void testWriteFenceIsRecordedForAPartitionWithoutALeader() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.deletePartitions(NAME, 1);
        drains.ctx.fenceBrokers(0, 1);
        assertEquals(NO_LEADER, drains.partition(topicId, 1).leader);
        // The fence is a decision of the controller. It needs nothing from the leader.
        assertEquals(List.of("fence 1"), drains.advanceAt(drains.drain(topicId, 1).writeFenceMs()));
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 1));
    }

    @Test
    void testWriteFencesOfSeveralTopicsAreRecordedByOneCheck() {
        Uuid fooId = drains.createTopic(NAME, 3, 0, 1);
        Uuid barId = drains.createTopic("bar", 2, 0, 1);
        long accepted = drains.now();
        drains.deletePartitions(NAME, 2);
        drains.deletePartitions("bar", 1);
        List<String> records = drains.advanceAt(accepted + GRACE_MS);
        assertEquals(2, records.size());
        assertEquals(State.WRITES_FENCED, drains.state(fooId, 2));
        assertEquals(State.WRITES_FENCED, drains.state(barId, 1));
    }

    @Test
    void testReopenDuringTheGracePeriodCancelsBeforeAnyWriteIsRejected() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        long accepted = drains.now();
        drains.deletePartitions(NAME, 1);
        drains.time.sleep(GRACE_MS - 1);
        assertEquals(List.of("cancel 1", "cancel 2"), drains.reopen(NAME, 3));
        // The fence time passes and nothing is fenced.
        assertEquals(List.of(), drains.advanceAt(accepted + GRACE_MS + TIMEOUT_MS));
        assertEquals(states(State.NOT_DRAINING, State.NOT_DRAINING, State.NOT_DRAINING), drains.states(topicId));
    }

    // ---- the seal

    @Test
    void testSealNeedsTheDeadline() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.CONFIRMED);
        long deadline = drains.drain(topicId, 1).deadlineMs();
        assertEquals(List.of(), drains.advanceAt(deadline - 1));
        assertEquals(State.CONFIRMED, drains.state(topicId, 1));
        assertEquals(List.of("seal 1"), drains.advanceAt(deadline));
        PartitionDrain sealed = drains.drain(topicId, 1);
        assertTrue(sealed.sealed());
        assertTrue(sealed.writesFenced());
        assertEquals(deadline, sealed.deadlineMs());
        assertEquals(drains.partition(topicId, 1).partitionEpoch, sealed.confirmedPartitionEpoch());
        assertFalse(sealed.hasFinalOffset());
    }

    @Test
    void testSealNeedsAConfirmation() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.WRITES_FENCED);
        long deadline = drains.drain(topicId, 1).deadlineMs();
        // The deadline passes without a confirmation: the partition stays as it is, for as long as it takes.
        assertEquals(List.of(), drains.advanceAt(deadline));
        assertEquals(List.of(), drains.advanceAt(deadline + 10 * TIMEOUT_MS));
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 1));
        assertEquals(1, drains.replication.numPendingDrainRemovals());

        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertEquals(List.of("seal 1"), drains.advance());
    }

    @Test
    void testConfirmationAfterTheDeadlineIsSealedByTheNextCheck() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.WRITES_FENCED);
        drains.sleepUntil(drains.drain(topicId, 1).deadlineMs() + 1);
        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        // The confirmation itself seals nothing.
        assertEquals(List.of("confirm 1@" + drains.partition(topicId, 1).partitionEpoch), drains.lastRecordsDescribed());
        assertEquals(State.CONFIRMED, drains.state(topicId, 1));
        assertEquals(List.of("seal 1"), drains.advance());
    }

    @Test
    void testSealNeedsACurrentConfirmation() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.CONFIRMED);
        // The follower fails before the deadline: the in-sync replica set that the leader vouched for has changed.
        drains.ctx.fenceBrokers(1);
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 1));
        assertEquals(List.of(), drains.advanceAt(drains.drain(topicId, 1).deadlineMs()));
        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertEquals(List.of("seal 1"), drains.advance());
    }

    @Test
    void testSealNeedsALeader() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.CONFIRMED);
        drains.ctx.fenceBrokers(0, 1);
        assertEquals(NO_LEADER, drains.partition(topicId, 1).leader);
        assertEquals(List.of(), drains.advanceAt(drains.drain(topicId, 1).deadlineMs()));
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 1));

        // A replica returns and becomes leader; it has to confirm before the partition is sealed.
        drains.ctx.unfenceBrokers(0, 1);
        assertNotEquals(NO_LEADER, drains.partition(topicId, 1).leader);
        assertEquals(List.of(), drains.advance());
        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertEquals(List.of("seal 1"), drains.advance());
    }

    @Test
    void testBlockedHighestIdBlocksTheLowerOnes() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.WRITES_FENCED);
        // Partitions 1 and 2 are confirmed, the highest ID is not.
        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertEquals(Errors.NONE, drains.confirm(topicId, 2));
        assertEquals(List.of(), drains.advanceAt(drains.drain(topicId, 3).deadlineMs()));
        assertEquals(states(State.NOT_DRAINING, State.CONFIRMED, State.CONFIRMED, State.WRITES_FENCED), drains.states(topicId));
        assertEquals(3, drains.replication.numPendingDrainRemovals());

        // Once the highest ID is confirmed, the whole tail is sealed, from the highest ID down.
        assertEquals(Errors.NONE, drains.confirm(topicId, 3));
        assertEquals(List.of("seal 3", "seal 2", "seal 1"), drains.advance());
    }

    @Test
    void testBlockedMiddleIdBlocksOnlyTheIdsBelowIt() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.WRITES_FENCED);
        assertEquals(Errors.NONE, drains.confirm(topicId, 3));
        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertEquals(List.of("seal 3"), drains.advanceAt(drains.drain(topicId, 3).deadlineMs()));
        assertEquals(states(State.NOT_DRAINING, State.CONFIRMED, State.WRITES_FENCED, State.SEALED), drains.states(topicId));

        // The highest ID can go: a safe lower partition is never removed around a blocked higher one.
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 3, 30L));
        assertNull(drains.partition(topicId, 3));
        assertEquals(List.of(), drains.advance());
        assertEquals(states(State.NOT_DRAINING, State.CONFIRMED, State.WRITES_FENCED), drains.states(topicId));

        assertEquals(Errors.NONE, drains.confirm(topicId, 2));
        assertEquals(List.of("seal 2", "seal 1"), drains.advance());
    }

    @Test
    void testLeaderlessHighestIdBlocksTheLowerOnes() {
        Uuid topicId = drains.createTopic(NAME, 1, 0, 1);
        // The tail lives on other brokers than the rest of the topic.
        drains.createPartitions(NAME, 2, List.of(List.of(0, 1)));
        drains.createPartitions(NAME, 3, List.of(List.of(2, 3)));
        drains.drainTo(NAME, topicId, 1, State.CONFIRMED);
        drains.ctx.fenceBrokers(2, 3);
        assertEquals(NO_LEADER, drains.partition(topicId, 2).leader);

        assertEquals(List.of(), drains.advanceAt(drains.drain(topicId, 2).deadlineMs()));
        assertEquals(states(State.NOT_DRAINING, State.CONFIRMED, State.WRITES_FENCED), drains.states(topicId));
        assertEquals(List.of(), drains.advance());

        drains.ctx.unfenceBrokers(2, 3);
        assertEquals(Errors.NONE, drains.confirm(topicId, 2));
        assertEquals(List.of("seal 2", "seal 1"), drains.advance());
    }

    @Test
    void testBlockedTopicDoesNotPreventAnotherTopicFromProgressing() {
        Uuid blockedId = drains.createTopic("blocked", 3, 0, 1);
        Uuid readyId = drains.createTopic("ready", 3, 0, 1);
        drains.drainTo("blocked", blockedId, 1, State.WRITES_FENCED);
        drains.drainTo("ready", readyId, 1, State.CONFIRMED);
        assertEquals(Errors.NONE, drains.confirm(blockedId, 1));

        List<String> records = drains.advanceAt(Math.max(drains.drain(blockedId, 2).deadlineMs(), drains.drain(readyId, 2).deadlineMs()));
        assertEquals(List.of("seal 2", "seal 1"), records);
        assertEquals(states(State.NOT_DRAINING, State.SEALED, State.SEALED), drains.states(readyId));
        assertEquals(states(State.NOT_DRAINING, State.CONFIRMED, State.WRITES_FENCED), drains.states(blockedId));
        assertEquals(List.of(2, 1), drains.removeDrainingTail(readyId));
        assertEquals(3, drains.retainedCount(blockedId));
    }

    @Test
    void testLowerPartitionWithAnEarlierDeadlineWaitsForTheHigherOnes() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1);
        drains.deletePartitions(NAME, 2);
        // The partitions that are added to the drain get a much shorter drain interval.
        drains.setTopicConfig(NAME, TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0");
        drains.setTopicConfig(NAME, TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "1000");
        drains.deletePartitions(NAME, 1);
        assertTrue(drains.drain(topicId, 1).deadlineMs() < drains.drain(topicId, 2).deadlineMs());

        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertEquals(List.of(), drains.advanceAt(drains.drain(topicId, 1).deadlineMs()));
        assertEquals(State.CONFIRMED, drains.state(topicId, 1));
        // It counts as pending: its own deadline has passed.
        assertEquals(1, drains.replication.numPendingDrainRemovals());

        assertEquals(List.of("fence 2", "fence 3"), drains.advanceAt(drains.drain(topicId, 3).writeFenceMs()));
        assertEquals(Errors.NONE, drains.confirm(topicId, 2));
        assertEquals(Errors.NONE, drains.confirm(topicId, 3));
        assertEquals(List.of(), drains.advanceAt(drains.drain(topicId, 3).deadlineMs() - 1));
        assertEquals(List.of("seal 3", "seal 2", "seal 1"), drains.advanceAt(drains.drain(topicId, 3).deadlineMs()));
    }

    @Test
    void testHigherPartitionIsSealedWithoutWaitingForLowerOnesThatJoinedLater() {
        // The usual case of an extension: the lower IDs joined the drain later.
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1);
        drains.drainTo(NAME, topicId, 3, State.CONFIRMED);
        long firstDeadline = drains.drain(topicId, 3).deadlineMs();
        drains.deletePartitions(NAME, 1);
        long secondFence = drains.drain(topicId, 1).writeFenceMs();
        assertTrue(secondFence < firstDeadline);

        assertEquals(List.of("fence 1", "fence 2"), drains.advanceAt(secondFence));
        assertEquals(List.of("seal 3"), drains.advanceAt(firstDeadline));
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 3, 3L));
        assertNull(drains.partition(topicId, 3));
        // The partitions that were added pass through their own drain interval.
        assertEquals(states(State.NOT_DRAINING, State.WRITES_FENCED, State.WRITES_FENCED), drains.states(topicId));
        assertEquals(secondFence + TIMEOUT_MS, drains.drain(topicId, 2).deadlineMs());
        assertEquals(List.of(2, 1), drains.removeDrainingTail(topicId));
    }

    @Test
    void testSealedPartitionStaysSealedWhenItsLeaderChanges() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.SEALED);
        PartitionDrain sealed = drains.drain(topicId, 1);
        drains.ctx.fenceBrokers(0);
        assertEquals(1, drains.partition(topicId, 1).leader);
        // A seal is not bound to the partition epoch: no new confirmation is needed.
        assertEquals(State.SEALED, drains.state(topicId, 1));
        assertEquals(sealed, drains.drain(topicId, 1));
        assertEquals(List.of(), drains.advance());
        // The new leader reports under the same condition.
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 1, 11L));
        assertNull(drains.partition(topicId, 1));
        // The leader epoch of the removed partition is the one of its last leader.
        assertEquals(new RemovedPartition(11L, 1), drains.removed(topicId, 1));
    }

    @Test
    void testLowerPartitionsAreSealedWhileAHigherOneAwaitsItsFinalOffset() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.WRITES_FENCED);
        assertEquals(Errors.NONE, drains.confirm(topicId, 2));
        assertEquals(List.of("seal 2"), drains.advanceAt(drains.drain(topicId, 2).deadlineMs()));
        // The highest ID is sealed but has not reported; partition 1 now gets its confirmation.
        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertEquals(List.of("seal 1"), drains.advance());
        assertEquals(states(State.NOT_DRAINING, State.SEALED, State.SEALED), drains.states(topicId));
    }

    // ---- the final offset and the removal

    @Test
    void testRemovalProceedsFromTheHighestIdDownOnEachReport() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.SEALED);

        // The lower IDs report first: their offsets are recorded and they wait.
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 1, 10L));
        assertEquals(List.of("final 1@10"), drains.lastRecordsDescribed());
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 20L));
        assertEquals(List.of("final 2@20"), drains.lastRecordsDescribed());
        assertEquals(states(State.NOT_DRAINING, State.READY_FOR_REMOVAL, State.READY_FOR_REMOVAL, State.SEALED), drains.states(topicId));
        assertEquals(List.of(), drains.advance());

        // The report of the highest ID removes the whole tail in order, without waiting for the periodic check.
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 3, 30L));
        assertEquals(List.of("final 3@30", "remove 3@30", "remove 2@20", "remove 1@10"), drains.lastRecordsDescribed());
        assertEquals(1, drains.retainedCount(topicId));
        assertEquals(new RemovedPartition(10L, 0), drains.removed(topicId, 1));
        assertEquals(new RemovedPartition(20L, 0), drains.removed(topicId, 2));
        assertEquals(new RemovedPartition(30L, 0), drains.removed(topicId, 3));
        drains.assertImageMatchesController(topicId);
    }

    @Test
    void testReportOfTheHighestIdStopsAtTheFirstPartitionWithoutAFinalOffset() {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.SEALED);
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 3, 30L));
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 1, 10L));

        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 4, 40L));
        assertEquals(List.of("final 4@40", "remove 4@40", "remove 3@30"), drains.lastRecordsDescribed());
        assertEquals(states(State.NOT_DRAINING, State.READY_FOR_REMOVAL, State.SEALED), drains.states(topicId));

        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 20L));
        assertEquals(List.of("final 2@20", "remove 2@20", "remove 1@10"), drains.lastRecordsDescribed());
    }

    @Test
    void testOneRequestReportsSeveralFinalOffsets() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.SEALED);
        var result = drains.send(0, Map.of(topicId, List.of(
            drains.report(topicId, 1).setLogEndOffset(10L),
            drains.report(topicId, 3).setLogEndOffset(30L),
            drains.report(topicId, 2).setLogEndOffset(20L))));
        result.response().topics().get(0).partitions().forEach(partition -> assertEquals(Errors.NONE.code(), partition.errorCode()));
        // The offsets are recorded in the order of the request, and the removals follow from the highest ID down.
        assertEquals(List.of("final 1@10", "final 3@30", "final 2@20", "remove 3@30", "remove 2@20", "remove 1@10"),
            drains.lastRecordsDescribed());
        assertEquals(1, drains.retainedCount(topicId));
    }

    @Test
    void testOneRequestReportsFinalOffsetsOfSeveralTopics() {
        Uuid fooId = drains.createTopic(NAME, 2, 0, 1);
        Uuid barId = drains.createTopic("bar", 2, 0, 1);
        drains.drainTo(NAME, fooId, 1, State.SEALED);
        drains.drainTo("bar", barId, 1, State.SEALED);
        drains.send(0, Map.of(
            fooId, List.of(drains.report(fooId, 1).setLogEndOffset(1L)),
            barId, List.of(drains.report(barId, 1).setLogEndOffset(2L))));
        assertEquals(4, drains.lastRecords().size());
        assertEquals(new RemovedPartition(1L, 0), drains.removed(fooId, 1));
        assertEquals(new RemovedPartition(2L, 0), drains.removed(barId, 1));
    }

    @Test
    void testRecordedFinalOffsetIsRemovedByThePeriodicCheck() {
        // The final offset and the removal are separate records. If the controller fails over between the two,
        // the next active controller removes the partition on its periodic check, without another report.
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.SEALED);
        for (int id = 2; id >= 1; id--) {
            PartitionDrain withOffset = drains.drain(topicId, id).withFinalOffset(finalOffsetOf(id));
            drains.replay(List.of(new ApiMessageAndVersion(withOffset.toRecord(topicId, id), (short) 0)));
        }
        assertEquals(states(State.NOT_DRAINING, State.READY_FOR_REMOVAL, State.READY_FOR_REMOVAL), drains.states(topicId));

        assertEquals(List.of("remove 2@1002", "remove 1@1001"), drains.advance());
        assertEquals(1, drains.retainedCount(topicId));
        assertEquals(List.of(), drains.advance());
    }

    @Test
    void testPeriodicCheckDoesNotRemoveBelowAPartitionWithoutAFinalOffset() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.READY_FOR_REMOVAL);
        assertEquals(states(State.NOT_DRAINING, State.READY_FOR_REMOVAL, State.SEALED), drains.states(topicId));
        assertEquals(List.of(), drains.advance());
        assertEquals(List.of(), drains.advanceAt(drains.now() + TIMEOUT_MS));
        assertEquals(3, drains.retainedCount(topicId));
        assertEquals(2, drains.replication.numPendingDrainRemovals());
    }

    @Test
    void testRecordedFinalOffsetStaysValid() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.SEALED);
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 1, 10L));
        // A repeated report, even with another offset, writes no further record.
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 1, 10L));
        assertEquals(List.of(), drains.lastRecordsDescribed());
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 1, 99L));
        assertEquals(List.of(), drains.lastRecordsDescribed());
        assertEquals(10L, drains.drain(topicId, 1).finalOffset());

        // The leader changes; the recorded offset is kept and the partition is removed without another report.
        drains.ctx.fenceBrokers(0);
        assertEquals(10L, drains.drain(topicId, 1).finalOffset());
        assertEquals(State.READY_FOR_REMOVAL, drains.state(topicId, 1));
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 20L));
        assertEquals(List.of("final 2@20", "remove 2@20", "remove 1@10"), drains.lastRecordsDescribed());
        assertEquals(new RemovedPartition(10L, 1), drains.removed(topicId, 1));
    }

    @Test
    void testSealedPartitionWithoutALeaderWaitsAndHoldsBackTheLowerOnes() {
        Uuid topicId = drains.createTopic(NAME, 1, 0, 1);
        drains.createPartitions(NAME, 2, List.of(List.of(0, 1)));
        drains.createPartitions(NAME, 3, List.of(List.of(2, 3)));
        drains.drainTo(NAME, topicId, 1, State.SEALED);
        drains.ctx.fenceBrokers(2, 3);
        assertEquals(NO_LEADER, drains.partition(topicId, 2).leader);

        // The lower partition reports; it cannot be removed around the higher one.
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 1, 10L));
        assertEquals(List.of("final 1@10"), drains.lastRecordsDescribed());
        assertEquals(List.of(), drains.advance());
        assertEquals(List.of(), drains.advanceAt(drains.now() + 10 * TIMEOUT_MS));
        assertEquals(states(State.NOT_DRAINING, State.READY_FOR_REMOVAL, State.SEALED), drains.states(topicId));

        // A replica returns, becomes leader and reports: both partitions go.
        drains.ctx.unfenceBrokers(2, 3);
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 20L));
        assertEquals(List.of("final 2@20", "remove 2@20", "remove 1@10"), drains.lastRecordsDescribed());
    }

    @Test
    void testPartitionWithARecordedFinalOffsetIsRemovedEvenIfItLosesItsLeader() {
        Uuid topicId = drains.createTopic(NAME, 1, 0, 1);
        drains.createPartitions(NAME, 2, List.of(List.of(2, 3)));
        drains.createPartitions(NAME, 3, List.of(List.of(0, 1)));
        drains.drainTo(NAME, topicId, 1, State.SEALED);
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 1, 10L));
        // Every replica of the lower partition fails after its final offset was recorded.
        drains.ctx.fenceBrokers(2, 3);
        assertEquals(NO_LEADER, drains.partition(topicId, 1).leader);
        int leaderEpochWithoutLeader = drains.partition(topicId, 1).leaderEpoch;
        assertEquals(State.READY_FOR_REMOVAL, drains.state(topicId, 1));

        // The recorded offset stays valid: nothing can have been appended, so no other report is needed.
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 20L));
        assertEquals(List.of("final 2@20", "remove 2@20", "remove 1@10"), drains.lastRecordsDescribed());
        // A partition that is created with this ID starts above every leader epoch of the removed one.
        assertEquals(new RemovedPartition(10L, leaderEpochWithoutLeader), drains.removed(topicId, 1));
        drains.ctx.unfenceBrokers(2, 3);
        drains.createPartitions(NAME, 2, List.of(List.of(2, 3)));
        assertEquals(leaderEpochWithoutLeader + 1, drains.partition(topicId, 1).startLeaderEpoch);
        assertEquals(10L, drains.partition(topicId, 1).startOffset);
    }

    @Test
    void testDrainOfATailWithoutALeaderIsAcceptedAndWaits() {
        Uuid topicId = drains.createTopic(NAME, 1, 0, 1);
        drains.createPartitions(NAME, 2, List.of(List.of(2, 3)));
        drains.ctx.fenceBrokers(2, 3);
        assertEquals(NO_LEADER, drains.partition(topicId, 1).leader);

        drains.deletePartitions(NAME, 1);
        assertEquals(List.of("fence 1"), drains.advanceAt(drains.drain(topicId, 1).writeFenceMs()));
        assertEquals(List.of(), drains.advanceAt(drains.drain(topicId, 1).deadlineMs()));
        assertEquals(List.of(), drains.advanceAt(drains.now() + 100 * TIMEOUT_MS));
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 1));
        assertEquals(1, drains.replication.numPendingDrainRemovals());

        // Without a leader the partition is not removed. It can be reopened, or wait for a replica to return.
        drains.ctx.unfenceBrokers(2, 3);
        assertEquals(List.of(1), drains.removeDrainingTail(topicId));
    }

    @Test
    void testFinalOffsetOfZeroIsAnOffset() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.SEALED);
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 1, 0L));
        assertEquals(List.of("final 1@0", "remove 1@0"), drains.lastRecordsDescribed());
        RemovePartitionRecord removal = (RemovePartitionRecord) drains.lastRecords().get(1).message();
        assertEquals(topicId, removal.topicId());
        assertEquals(0L, removal.finalOffset());
        assertEquals(0, drains.lastRecords().get(1).version());
        assertEquals(new RemovedPartition(0L, 0), drains.removed(topicId, 1));
    }

    @Test
    void testRemovalRecordsTheLeaderEpochThatThePartitionHadWhenItWasRemoved() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.deletePartitions(NAME, 1);
        // Leadership moves back and forth during the drain.
        drains.ctx.fenceBrokers(0);
        drains.ctx.fenceBrokers(1);
        drains.ctx.unfenceBrokers(0, 1);
        int leaderEpoch = drains.partition(topicId, 1).leaderEpoch;
        assertTrue(leaderEpoch >= 2);

        assertEquals(List.of(1), drains.removeDrainingTail(topicId));
        assertEquals(new RemovedPartition(finalOffsetOf(1), leaderEpoch), drains.removed(topicId, 1));
    }

    // ---- several drains

    @Test
    void testExtendedDrainFromTenToSevenToFive() {
        Uuid topicId = drains.createTopic(NAME, 10, 0, 1);
        long first = drains.now();
        drains.deletePartitions(NAME, 7);
        drains.time.sleep(GRACE_MS / 2);
        long second = drains.now();
        drains.deletePartitions(NAME, 5);

        // Partitions 5 and 6 pass through their own write grace period and drain interval.
        assertEquals(List.of("fence 7", "fence 8", "fence 9"), drains.advanceAt(first + GRACE_MS));
        assertEquals(List.of("fence 5", "fence 6"), drains.advanceAt(second + GRACE_MS));
        for (int id = 5; id < 10; id++) {
            assertEquals(Errors.NONE, drains.confirm(topicId, id));
        }
        assertEquals(List.of("seal 9", "seal 8", "seal 7"), drains.advanceAt(first + GRACE_MS + TIMEOUT_MS));
        // Removal proceeds from the highest ID.
        for (int id = 9; id >= 7; id--) {
            assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, id, finalOffsetOf(id)));
            assertNull(drains.partition(topicId, id));
        }
        assertEquals(List.of(), drains.advanceAt(second + GRACE_MS + TIMEOUT_MS - 1));
        assertEquals(List.of("seal 6", "seal 5"), drains.advanceAt(second + GRACE_MS + TIMEOUT_MS));
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 6, finalOffsetOf(6)));
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 5, finalOffsetOf(5)));
        assertEquals(5, drains.retainedCount(topicId));
        assertTrue(drains.drainingIds(topicId).isEmpty());
        drains.assertImageMatchesController(topicId);
    }

    @Test
    void testTopicsDrainIndependently() {
        Uuid fooId = drains.createTopic(NAME, 3, 0, 1);
        Uuid barId = drains.createTopic("bar", 3, Map.of(
            TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "1000",
            TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "2000"), 0, 1);
        drains.deletePartitions(NAME, 2);
        drains.deletePartitions("bar", 1);

        assertEquals(List.of(2, 1), drains.removeDrainingTail(barId));
        // foo is still in its grace period, having been fenced by none of the checks that advanced bar.
        assertEquals(State.WRITE_GRACE, drains.state(fooId, 2));
        assertEquals(1, drains.retainedCount(barId));
        assertEquals(List.of(2), drains.removeDrainingTail(fooId));
    }

    // ---- shrink, grow, shrink

    @Test
    void testShrinkGrowShrinkAfterRemoval() {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        PartitionRegistration retained0 = drains.partition(topicId, 0);

        // 5 -> 2: the tail is removed.
        assertEquals(List.of(4, 3, 2), drains.removeTail(NAME, topicId, 2));
        assertEquals(2, drains.retainedCount(topicId));

        // 2 -> 5: the removed IDs are created again, each continuing where the removed partition ended.
        assertEquals(List.of("create 2", "create 3", "create 4"), drains.createPartitions(NAME, 5));
        for (int id = 2; id < 5; id++) {
            PartitionRegistration recreated = drains.partition(topicId, id);
            assertEquals(1, recreated.startLeaderEpoch);
            assertEquals(1, recreated.leaderEpoch);
            assertEquals(finalOffsetOf(id), recreated.startOffset);
            assertEquals(0, recreated.partitionEpoch);
            assertNull(drains.removed(topicId, id), "The entry of an ID is dropped when the ID is created again");
            assertEquals(State.NOT_DRAINING, drains.state(topicId, id));
        }

        // 5 -> 3: the recreated partitions drain like any other.
        assertEquals(List.of(4, 3), drains.removeTail(NAME, topicId, 3));
        assertEquals(new RemovedPartition(finalOffsetOf(4), 1), drains.removed(topicId, 4));
        assertEquals(new RemovedPartition(finalOffsetOf(3), 1), drains.removed(topicId, 3));
        assertNull(drains.removed(topicId, 2));
        assertEquals(1, drains.partition(topicId, 2).startLeaderEpoch);

        // The partitions that were never removed kept their identity throughout.
        assertEquals(retained0, drains.partition(topicId, 0));
        assertEquals(0, drains.partition(topicId, 0).startLeaderEpoch);
        assertEquals(0L, drains.partition(topicId, 0).startOffset);
        drains.assertImageMatchesController(topicId);
    }

    @Test
    void testShrinkGrowShrinkBeforeRemoval() {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        List<PartitionRegistration> original = List.of(drains.partition(topicId, 2), drains.partition(topicId, 3), drains.partition(topicId, 4));

        // 5 -> 2, and back to 5 before anything is removed: the partitions are reopened with their logs.
        drains.drainTo(NAME, topicId, 2, State.SEALED);
        assertEquals(List.of("cancel 2", "cancel 3", "cancel 4"), drains.createPartitions(NAME, 5));
        assertEquals(original, List.of(drains.partition(topicId, 2), drains.partition(topicId, 3), drains.partition(topicId, 4)));
        assertTrue(drains.drainingIds(topicId).isEmpty());

        // 5 -> 3: a new drain starts from an empty state, with new times.
        long accepted = drains.now();
        drains.deletePartitions(NAME, 3);
        assertEquals(states(State.NOT_DRAINING, State.NOT_DRAINING, State.NOT_DRAINING, State.WRITE_GRACE, State.WRITE_GRACE),
            drains.states(topicId));
        assertEquals(accepted + GRACE_MS, drains.drain(topicId, 4).writeFenceMs());
        assertEquals(List.of(4, 3), drains.removeDrainingTail(topicId));
        assertEquals(original.get(0), drains.partition(topicId, 2));
    }

    @Test
    void testShrinkGrowShrinkAcrossAPartlyRemovedTail() {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        PartitionRegistration original3 = drains.partition(topicId, 3);
        // 5 -> 2: partition 4 is removed, 3 and 2 are sealed.
        drains.drainTo(NAME, topicId, 2, State.SEALED);
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 4, 444L));
        assertEquals(states(State.NOT_DRAINING, State.NOT_DRAINING, State.SEALED, State.SEALED), drains.states(topicId));

        // 2 -> 5: one request reopens what is retained and creates what was removed.
        assertEquals(List.of("cancel 2", "cancel 3", "create 4"), drains.createPartitions(NAME, 5));
        assertEquals(original3, drains.partition(topicId, 3));
        assertEquals(0, drains.partition(topicId, 3).startLeaderEpoch);
        assertEquals(1, drains.partition(topicId, 4).startLeaderEpoch);
        assertEquals(444L, drains.partition(topicId, 4).startOffset);
        assertNull(drains.removed(topicId, 4));

        // 5 -> 3.
        assertEquals(List.of(4, 3), drains.removeTail(NAME, topicId, 3));
        assertEquals(new RemovedPartition(finalOffsetOf(4), 1), drains.removed(topicId, 4));
        assertEquals(new RemovedPartition(finalOffsetOf(3), 0), drains.removed(topicId, 3));
        drains.assertImageMatchesController(topicId);
    }

    @Test
    void testEveryRecreationStartsAboveTheLeaderEpochsBeforeIt() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        int previousStart = 0;
        long previousOffset = 0L;
        for (int cycle = 1; cycle <= 4; cycle++) {
            drains.deletePartitions(NAME, 2);
            // A leader change during the drain raises the leader epoch at which the partition ends.
            drains.ctx.fenceBrokers(0);
            drains.ctx.unfenceBrokers(0);
            int finalLeaderEpoch = drains.partition(topicId, 2).leaderEpoch;
            drains.takeTo(topicId, List.of(2), State.SEALED);
            long finalOffset = previousOffset + 100 * cycle;
            assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, finalOffset));
            assertEquals(new RemovedPartition(finalOffset, finalLeaderEpoch), drains.removed(topicId, 2));

            drains.createPartitions(NAME, 3);
            PartitionRegistration recreated = drains.partition(topicId, 2);
            assertEquals(finalLeaderEpoch + 1, recreated.startLeaderEpoch);
            assertEquals(recreated.startLeaderEpoch, recreated.leaderEpoch);
            assertEquals(finalOffset, recreated.startOffset);
            assertTrue(recreated.startLeaderEpoch > previousStart);
            assertTrue(recreated.startOffset > previousOffset);
            previousStart = recreated.startLeaderEpoch;
            previousOffset = recreated.startOffset;
        }
        assertEquals(0, drains.partition(topicId, 0).startLeaderEpoch);
        drains.assertImageMatchesController(topicId);
    }

    // ---- topic deletion

    @ParameterizedTest
    @EnumSource(value = State.class, names = {"WRITE_GRACE", "WRITES_FENCED", "CONFIRMED", "SEALED", "READY_FOR_REMOVAL"})
    void testTopicDeletionSupersedesTheDrainAtEveryStep(State state) {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1);
        Uuid otherId = drains.createTopic("bar", 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, state);
        drains.deletePartitions("bar", 1);
        var staleReport = drains.report(topicId, 3);

        drains.ctx.deleteTopic(anonymousContextFor(ApiKeys.DELETE_TOPICS), topicId);

        for (int id = 0; id < 4; id++) {
            assertNull(drains.partition(topicId, id));
            assertNull(drains.drain(topicId, id));
        }
        // Later checks skip the absent topic, and the drain of the other topic is not disturbed.
        assertEquals(0, drains.replication.numPendingDrainRemovals());
        assertEquals(Errors.UNKNOWN_TOPIC_ID, drains.sendAs(0, topicId, staleReport));
        assertEquals(Errors.UNKNOWN_TOPIC_ID, drains.sendAs(0, topicId, staleReport.setLogEndOffset(5L)));
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, drains.deletePartitionsError(NAME, 1));
        assertEquals(List.of(1), drains.removeDrainingTail(otherId));
        assertEquals(List.of(), drains.advanceAt(drains.now() + 10 * TIMEOUT_MS));
    }

    @Test
    void testTopicThatReusesTheNameInheritsNothing() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1);
        drains.drainTo(NAME, topicId, 2, State.SEALED);
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 3, 333L));
        assertNotNull(drains.removed(topicId, 3));
        drains.ctx.deleteTopic(anonymousContextFor(ApiKeys.DELETE_TOPICS), topicId);
        assertNull(drains.removed(topicId, 3));

        Uuid recreatedId = drains.createTopic(NAME, 3, 0, 1);
        assertNotEquals(topicId, recreatedId);
        assertEquals(states(State.NOT_DRAINING, State.NOT_DRAINING, State.NOT_DRAINING), drains.states(recreatedId));
        assertEquals(Errors.INVALID_REQUEST, drains.confirm(recreatedId, 2));
        assertEquals(List.of(), drains.advance());
        // The new topic has never had a partition 3: it starts at leader epoch 0 and offset 0.
        assertEquals(List.of("create 3"), drains.createPartitions(NAME, 4));
        assertEquals(0, drains.partition(recreatedId, 3).startLeaderEpoch);
        assertEquals(0L, drains.partition(recreatedId, 3).startOffset);
        assertNull(drains.removed(recreatedId, 3));
    }

    // ---- leader election and reassignment during a drain

    @Test
    void testPreferredLeaderElectionDuringADrain() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.WRITES_FENCED);
        // Leadership moves away from the preferred replica and the replica comes back into sync.
        drains.ctx.fenceBrokers(0);
        drains.ctx.unfenceBrokers(0);
        drains.ctx.alterPartition(new TopicIdPartition(topicId, 1), 1, List.of(
            new BrokerState().setBrokerId(1).setBrokerEpoch(drains.ctx.currentBrokerEpoch(1)),
            new BrokerState().setBrokerId(0).setBrokerEpoch(drains.ctx.currentBrokerEpoch(0))), LeaderRecoveryState.RECOVERED);
        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertEquals(State.CONFIRMED, drains.state(topicId, 1));

        // Leader election remains allowed for a retained draining partition.
        electLeader(ElectionType.PREFERRED, NAME, 1);
        assertEquals(0, drains.partition(topicId, 1).leader);
        // The election changed the partition epoch, so the new leader has to confirm.
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 1));
        assertEquals(List.of(), drains.advanceAt(drains.drain(topicId, 1).deadlineMs()));
        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertEquals(List.of("seal 1"), drains.advance());
    }

    @Test
    void testUncleanLeaderElectionOfAnUnsealedPartitionNeedsANewConfirmation() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.CONFIRMED);
        // The follower drops out of the ISR, then the leader fails: no in-sync replica is left.
        drains.ctx.fenceBrokers(1);
        drains.ctx.fenceBrokers(0, 1);
        assertEquals(NO_LEADER, drains.partition(topicId, 1).leader);
        drains.ctx.unfenceBrokers(1);
        assertEquals(NO_LEADER, drains.partition(topicId, 1).leader);

        electLeader(ElectionType.UNCLEAN, NAME, 1);
        assertEquals(1, drains.partition(topicId, 1).leader);
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 1));
        assertEquals(List.of(), drains.advanceAt(drains.drain(topicId, 1).deadlineMs()));
        // The new leader may have an open transaction; nothing is removed until it confirms.
        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertEquals(List.of("seal 1"), drains.advance());
    }

    @Test
    void testUncleanLeaderElectionKeepsARecordedFinalOffset() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.SEALED);
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 1, 10L));
        drains.ctx.fenceBrokers(1);
        drains.ctx.fenceBrokers(0, 1);
        drains.ctx.unfenceBrokers(1);
        electLeader(ElectionType.UNCLEAN, NAME, 1);
        electLeader(ElectionType.UNCLEAN, NAME, 2);

        assertEquals(10L, drains.drain(topicId, 1).finalOffset());
        assertEquals(State.READY_FOR_REMOVAL, drains.state(topicId, 1));
        // The sealed partition without a recorded offset is reported by its new leader.
        assertEquals(State.SEALED, drains.state(topicId, 2));
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 5L));
        assertEquals(List.of("final 2@5", "remove 2@5", "remove 1@10"), drains.lastRecordsDescribed());
    }

    @ParameterizedTest
    @EnumSource(value = State.class, names = {"WRITE_GRACE", "WRITES_FENCED", "CONFIRMED", "SEALED"})
    void testReassignmentOfADrainingPartitionIsAllowed(State state) {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, state);
        PartitionDrain before = drains.drain(topicId, 1);
        int epochBefore = drains.partition(topicId, 1).partitionEpoch;

        reassign(NAME, 1, List.of(0, 1, 2));

        assertArrayEquals(new int[] {2}, drains.partition(topicId, 1).addingReplicas);
        assertEquals(List.of(1), listedReassignments());
        assertTrue(drains.partition(topicId, 1).partitionEpoch > epochBefore);
        // The drain record is untouched; what the confirmation is worth follows from the new partition epoch.
        assertEquals(before, drains.drain(topicId, 1));
        assertEquals(state == State.CONFIRMED ? State.WRITES_FENCED : state, drains.state(topicId, 1));
        drains.assertImageMatchesController(topicId);
    }

    @Test
    void testConfirmationIsRenewedAfterEachStepOfAReassignment() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.CONFIRMED);

        reassign(NAME, 1, List.of(0, 1, 2));
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 1));
        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertEquals(State.CONFIRMED, drains.state(topicId, 1));

        // The new replica catches up, which completes the reassignment and changes the epoch once more.
        drains.ctx.alterPartition(new TopicIdPartition(topicId, 1), 0, List.of(
            new BrokerState().setBrokerId(0).setBrokerEpoch(drains.ctx.currentBrokerEpoch(0)),
            new BrokerState().setBrokerId(1).setBrokerEpoch(drains.ctx.currentBrokerEpoch(1)),
            new BrokerState().setBrokerId(2).setBrokerEpoch(drains.ctx.currentBrokerEpoch(2))), LeaderRecoveryState.RECOVERED);
        assertArrayEquals(new int[] {0, 1, 2}, drains.partition(topicId, 1).replicas);
        assertEquals(List.of(), listedReassignments());
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 1));
        assertEquals(List.of(), drains.advanceAt(drains.drain(topicId, 1).deadlineMs()));

        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        assertEquals(List.of("seal 1"), drains.advance());
        assertEquals(List.of(1), drains.removeDrainingTail(topicId));
    }

    @Test
    void testReassignmentOfADrainingPartitionCanBeCancelled() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.WRITES_FENCED);
        reassign(NAME, 1, List.of(0, 1, 2));
        assertEquals(List.of(1), listedReassignments());
        // A null replica list cancels the reassignment.
        reassign(NAME, 1, null);
        assertEquals(List.of(), listedReassignments());
        assertArrayEquals(new int[] {0, 1}, drains.partition(topicId, 1).replicas);
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 1));
        assertEquals(List.of(1), drains.removeDrainingTail(topicId));
    }

    @Test
    void testRemovalDuringAReassignmentLeavesNoReassignmentListed() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.deletePartitions(NAME, 1);
        reassign(NAME, 1, List.of(0, 1, 2));
        reassign(NAME, 0, List.of(0, 1, 3));
        assertEquals(List.of(0, 1), listedReassignments().stream().sorted().toList());

        assertEquals(List.of(1), drains.removeDrainingTail(topicId));
        // Removal ends the reassignment of the removed ID. The one of the retained partition goes on.
        assertEquals(List.of(0), listedReassignments());
        assertArrayEquals(new int[] {3}, drains.partition(topicId, 0).addingReplicas);
    }

    @Test
    void testRecreatedPartitionIsListedOnceWhenItIsReassigned() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.deletePartitions(NAME, 1);
        reassign(NAME, 1, List.of(0, 1, 2));
        assertEquals(List.of(1), drains.removeDrainingTail(topicId));
        assertEquals(List.of(), listedReassignments());

        // The ID is created again and is not being reassigned.
        drains.createPartitions(NAME, 2, List.of(List.of(0, 1)));
        assertEquals(List.of(), listedReassignments());
        // A reassignment of the recreated partition is listed like any other, exactly once.
        reassign(NAME, 1, List.of(0, 1, 3));
        assertEquals(List.of(1), listedReassignments());
        reassign(NAME, 1, null);
        assertEquals(List.of(), listedReassignments());
    }

    @Test
    void testChangesToOtherPartitionsDoNotVoidAConfirmation() {
        Uuid topicId = drains.createTopic(NAME, 1, 2, 3);
        drains.createPartitions(NAME, 2, List.of(List.of(0, 1)));
        drains.drainTo(NAME, topicId, 1, State.CONFIRMED);
        // Brokers 2 and 3 host no replica of the draining partition.
        drains.ctx.fenceBrokers(2);
        assertEquals(3, drains.partition(topicId, 0).leader);
        assertEquals(State.CONFIRMED, drains.state(topicId, 1));
        assertEquals(List.of("seal 1"), drains.advanceAt(drains.drain(topicId, 1).deadlineMs()));
    }

    // ---- the number of pending removals

    @Test
    void testNumPendingDrainRemovalsFollowsTheDrain() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        assertEquals(0, drains.replication.numPendingDrainRemovals());
        drains.deletePartitions(NAME, 1);
        assertEquals(0, drains.replication.numPendingDrainRemovals());
        long deadline = drains.drain(topicId, 2).deadlineMs();

        // In the grace period the deadline is only planned, however late it is.
        drains.sleepUntil(deadline + 5);
        assertEquals(0, drains.replication.numPendingDrainRemovals());
        // The late fence moves the deadline.
        drains.advance();
        assertEquals(0, drains.replication.numPendingDrainRemovals());
        long movedDeadline = drains.drain(topicId, 2).deadlineMs();
        assertTrue(movedDeadline > deadline);
        drains.sleepUntil(movedDeadline - 1);
        assertEquals(0, drains.replication.numPendingDrainRemovals());
        drains.sleepUntil(movedDeadline);
        assertEquals(2, drains.replication.numPendingDrainRemovals());

        drains.takeTo(topicId, List.of(1, 2), State.SEALED);
        assertEquals(2, drains.replication.numPendingDrainRemovals());
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 2L));
        assertEquals(1, drains.replication.numPendingDrainRemovals());
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 1, 1L));
        assertEquals(0, drains.replication.numPendingDrainRemovals());
    }

    @Test
    void testNumPendingDrainRemovalsFallsWhenADrainIsCancelled() {
        Uuid topicId = drains.createImmediateTopic(NAME, 4, 0, 1);
        drains.deletePartitions(NAME, 1);
        assertEquals(3, drains.replication.numPendingDrainRemovals());
        drains.reopen(NAME, 3);
        assertEquals(1, drains.replication.numPendingDrainRemovals());
        drains.reopen(NAME, 4);
        assertEquals(0, drains.replication.numPendingDrainRemovals());
        assertTrue(drains.drainingIds(topicId).isEmpty());
    }

    // ---- the record limit of the periodic check

    @Test
    void testPeriodicCheckContinuesAfterReachingTheRecordLimit() {
        PartitionDrainTestContext limited = new PartitionDrainTestContext.Builder().setMaxRecordsPerBatch(10).build();
        List<Uuid> topicIds = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            Uuid topicId = limited.createImmediateTopic("topic" + i, 3, 0, 1);
            topicIds.add(topicId);
            limited.deletePartitions("topic" + i, 1);
            assertEquals(Errors.NONE, limited.confirm(topicId, 1));
            assertEquals(Errors.NONE, limited.confirm(topicId, 2));
        }

        // Twelve partitions are ready to be sealed. A check that reaches the limit asks to be run again soon.
        int checks = 0;
        int sealed = 0;
        boolean again = true;
        while (again) {
            var result = limited.replication.maybeAdvancePartitionDrains();
            assertFalse(result.isAtomic());
            // The records of one topic are never cut apart.
            assertEquals(0, result.records().size() % 2);
            sealed += result.records().size();
            again = result.response();
            assertEquals(result.records().size() >= 10, again);
            limited.replay(result.records());
            checks++;
            assertTrue(checks < 10, "The periodic check does not come to an end");
        }
        assertEquals(12, sealed);
        assertEquals(2, checks);
        for (Uuid topicId : topicIds) {
            assertEquals(states(State.NOT_DRAINING, State.SEALED, State.SEALED), limited.states(topicId));
        }
        assertEquals(List.of(), limited.advance());
    }
}
