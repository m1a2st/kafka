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

import org.apache.kafka.clients.admin.FeatureUpdate;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.AlterPartitionRequestData.BrokerState;
import org.apache.kafka.common.message.CreatePartitionsRequestData.CreatePartitionsTopic;
import org.apache.kafka.common.message.CreateTopicsRequestData;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopic;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.image.writer.ImageWriterOptions;
import org.apache.kafka.image.writer.RecordListWriter;
import org.apache.kafka.metadata.LeaderRecoveryState;
import org.apache.kafka.metadata.PartitionDrain;
import org.apache.kafka.metadata.PartitionDrain.State;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.RemovedPartition;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.server.common.TopicIdPartition;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.kafka.controller.ControllerRequestContextUtil.anonymousContextFor;
import static org.apache.kafka.controller.ControllerRequestContextUtil.anonymousContextWithMutationQuotaExceededFor;
import static org.apache.kafka.controller.PartitionDrainTestContext.GRACE_MS;
import static org.apache.kafka.controller.PartitionDrainTestContext.TIMEOUT_MS;
import static org.apache.kafka.controller.PartitionDrainTestContext.finalOffsetOf;
import static org.apache.kafka.metadata.LeaderConstants.NO_LEADER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CreatePartitions on a topic that is draining or has lost partitions (reopening and recreation), and what the
 * controller keeps of drains and removals across replay: uncommitted records that are rolled back, snapshots
 * that a new controller starts from, and metadata versions that do not support partition deletion.
 */
@Timeout(60)
class ControllerPartitionDeletionReviewTest {
    private static final String NAME = "deletion-review";

    private final PartitionDrainTestContext drains = new PartitionDrainTestContext();

    /**
     * Everything that the controller knows about the partitions of a topic, for comparing two points in time.
     */
    private static String describe(PartitionDrainTestContext drains, Uuid topicId) {
        StringBuilder description = new StringBuilder();
        for (int id = 0; id < 12; id++) {
            description.append(id).append(": ").append(drains.partition(topicId, id))
                .append(" drain=").append(drains.drain(topicId, id))
                .append(" removed=").append(drains.removed(topicId, id)).append('\n');
        }
        return description.toString();
    }

    /**
     * A controller that starts from a snapshot of everything that the given controller has replayed.
     */
    private static PartitionDrainTestContext restoreFromSnapshot(PartitionDrainTestContext source, MockTime time) {
        RecordListWriter writer = new RecordListWriter();
        source.image().write(writer, new ImageWriterOptions.Builder(MetadataVersion.IBP_4_5_IV2).build());
        PartitionDrainTestContext restored = new PartitionDrainTestContext.Builder().setTime(time).build();
        restored.replay(writer.records());
        return restored;
    }

    // ---- reopening

    @ParameterizedTest
    @EnumSource(value = State.class, names = {"WRITE_GRACE", "WRITES_FENCED", "CONFIRMED", "SEALED", "READY_FOR_REMOVAL"})
    void testReopenFromEveryStepCancelsTheDrain(State state) {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        List<PartitionRegistration> before = List.of(drains.partition(topicId, 2), drains.partition(topicId, 3), drains.partition(topicId, 4));
        drains.drainTo(NAME, topicId, 2, state);

        var result = drains.createPartitionsResult(NAME, 5, null);

        assertEquals(Errors.NONE.code(), result.response().get(0).errorCode());
        assertTrue(result.isAtomic());
        assertEquals(3, result.records().size());
        for (int i = 0; i < 3; i++) {
            assertEquals(0, result.records().get(i).version());
            // The cancellation lifts the write fence and the seal and discards everything else of the drain.
            assertEquals(new PartitionDrainingRecord().setTopicId(topicId).setPartitionId(2 + i)
                .setDeadlineMs(-1L).setWriteFenceMs(-1L).setWritesFenced(false)
                .setConfirmedPartitionEpoch(-1).setSealed(false).setFinalOffset(-1L), result.records().get(i).message());
        }
        // Validation itself cancels nothing before the records are committed.
        assertEquals(List.of(2, 3, 4), drains.drainingIds(topicId));
        drains.replay(result.records());

        assertTrue(drains.drainingIds(topicId).isEmpty());
        assertEquals(List.of(State.NOT_DRAINING, State.NOT_DRAINING, State.NOT_DRAINING, State.NOT_DRAINING, State.NOT_DRAINING),
            drains.states(topicId));
        // The partitions keep their logs, offsets and replica assignments: their registrations are unchanged.
        assertEquals(before, List.of(drains.partition(topicId, 2), drains.partition(topicId, 3), drains.partition(topicId, 4)));
        for (int id = 2; id < 5; id++) {
            assertNull(drains.removed(topicId, id));
        }
        assertEquals(0, drains.replication.numPendingDrainRemovals());
        // Nothing of the drain is left to act on.
        assertEquals(List.of(), drains.advanceAt(drains.now() + GRACE_MS + 2 * TIMEOUT_MS));
        assertEquals(Errors.INVALID_REQUEST, drains.confirm(topicId, 4));
        assertEquals(Errors.INVALID_REQUEST, drains.reportFinalOffset(topicId, 4, 10L));
        assertEquals(5, drains.retainedCount(topicId));
        drains.assertImageMatchesController(topicId);
    }

    @ParameterizedTest
    @EnumSource(value = State.class, names = {"WRITE_GRACE", "WRITES_FENCED", "CONFIRMED", "SEALED", "READY_FOR_REMOVAL"})
    void testReopenOnlyRequestFromEveryStep(State state) {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        drains.drainTo(NAME, topicId, 2, state);
        // An empty assignment list: the request reopens and must not create anything.
        assertEquals(List.of("cancel 2", "cancel 3", "cancel 4"), drains.reopen(NAME, 5));
        assertTrue(drains.drainingIds(topicId).isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = State.class, names = {"WRITE_GRACE", "WRITES_FENCED", "CONFIRMED", "SEALED", "READY_FOR_REMOVAL"})
    void testPartialReopenLeavesTheRestOfTheTailDraining(State state) {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        drains.drainTo(NAME, topicId, 2, state);
        PartitionDrain drain3 = drains.drain(topicId, 3);
        PartitionDrain drain4 = drains.drain(topicId, 4);
        List<State> statesBefore = drains.states(topicId);

        // Target three reopens partition 2 only: the higher IDs continue draining, with their state and times.
        assertEquals(List.of("cancel 2"), drains.reopen(NAME, 3));
        assertEquals(List.of(3, 4), drains.drainingIds(topicId));
        assertEquals(drain3, drains.drain(topicId, 3));
        assertEquals(drain4, drains.drain(topicId, 4));
        assertEquals(statesBefore.subList(3, 5), drains.states(topicId).subList(3, 5));
        assertEquals(State.NOT_DRAINING, drains.state(topicId, 2));

        assertEquals(List.of("cancel 3"), drains.reopen(NAME, 4));
        assertEquals(drain4, drains.drain(topicId, 4));
        // The rest of the tail goes on to removal.
        assertEquals(List.of(4), drains.removeDrainingTail(topicId));
        assertEquals(4, drains.retainedCount(topicId));
        drains.assertImageMatchesController(topicId);
    }

    @Test
    void testTargetIsTheActiveCount() {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        drains.deletePartitions(NAME, 2);
        // Five retained partitions, two active ones. A target that does not increase the active count is invalid.
        assertEquals(Errors.INVALID_PARTITIONS, drains.createPartitionsError(NAME, 2, null));
        assertEquals(Errors.INVALID_PARTITIONS, drains.createPartitionsError(NAME, 1, null));
        assertEquals(Errors.INVALID_PARTITIONS, drains.createPartitionsError(NAME, 0, null));
        assertEquals(Errors.INVALID_PARTITIONS, drains.createPartitionsError(NAME, 2, List.of()));
        assertEquals(List.of(2, 3, 4), drains.drainingIds(topicId));
        // A target within the retained count is an increase of the active count.
        assertEquals(List.of("cancel 2"), drains.createPartitions(NAME, 3));
        assertEquals(Errors.INVALID_PARTITIONS, drains.createPartitionsError(NAME, 3, null));
        assertEquals(List.of("cancel 3", "cancel 4"), drains.createPartitions(NAME, 5));
        assertEquals(Errors.INVALID_PARTITIONS, drains.createPartitionsError(NAME, 5, null));
    }

    @Test
    void testInvalidPartitionsMessageNamesTheActiveCount() {
        drains.createTopic(NAME, 5, 0, 1);
        drains.deletePartitions(NAME, 2);
        var same = drains.createPartitionsResult(NAME, 2, null);
        assertEquals("Topic already has 2 partition(s).", same.response().get(0).errorMessage());
        var lower = drains.createPartitionsResult(NAME, 1, null);
        assertTrue(lower.response().get(0).errorMessage().contains("currently has 2 partition(s)"), lower.response().get(0).errorMessage());
    }

    @Test
    void testOneRequestReopensAndCreates() {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        drains.drainTo(NAME, topicId, 3, State.SEALED);
        // Assignments are supplied only for the partitions that are physically new.
        assertEquals(List.of("cancel 3", "cancel 4", "create 5", "create 6"),
            drains.createPartitions(NAME, 7, List.of(List.of(1, 2), List.of(2, 0))));
        assertTrue(drains.drainingIds(topicId).isEmpty());
        assertEquals(7, drains.retainedCount(topicId));
        assertEquals(1, drains.partition(topicId, 5).leader);
        assertEquals(2, drains.partition(topicId, 6).leader);
        // IDs that the topic never had start at leader epoch 0 and offset 0.
        for (int id = 5; id < 7; id++) {
            assertEquals(0, drains.partition(topicId, id).startLeaderEpoch);
            assertEquals(0, drains.partition(topicId, id).leaderEpoch);
            assertEquals(0L, drains.partition(topicId, id).startOffset);
        }
        drains.assertImageMatchesController(topicId);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 3, 4})
    void testAssignmentsMustCoverExactlyTheNewPartitions(int assignments) {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        drains.deletePartitions(NAME, 3);
        List<List<Integer>> replicas = new ArrayList<>();
        for (int i = 0; i < assignments; i++) {
            replicas.add(List.of(0, 1));
        }
        // Target seven: two partitions are reopened and two are new, so exactly two assignments are needed.
        assertEquals(Errors.INVALID_REPLICA_ASSIGNMENT, drains.createPartitionsError(NAME, 7, replicas));
        assertEquals(List.of(3, 4), drains.drainingIds(topicId));
        assertEquals(5, drains.retainedCount(topicId));
    }

    @Test
    void testAssignmentForAReopenedPartitionIsRejected() {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        drains.deletePartitions(NAME, 3);
        // The retained partitions keep their replicas; a request cannot give them new ones.
        assertEquals(Errors.INVALID_REPLICA_ASSIGNMENT, drains.createPartitionsError(NAME, 5, List.of(List.of(0, 1), List.of(0, 1))));
        assertEquals(Errors.INVALID_REPLICA_ASSIGNMENT, drains.createPartitionsError(NAME, 4, List.of(List.of(0, 1))));
        assertEquals(List.of(3, 4), drains.drainingIds(topicId));
    }

    @Test
    void testReopenOnlyRequestCannotCreatePartitions() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        drains.deletePartitions(NAME, 2);
        var result = drains.createPartitionsResult(NAME, 4, List.of());
        assertEquals(Errors.INVALID_REPLICA_ASSIGNMENT.code(), result.response().get(0).errorCode());
        assertTrue(result.records().isEmpty());
        // Nothing was reopened either.
        assertEquals(List.of(2), drains.drainingIds(topicId));
        assertEquals(3, drains.retainedCount(topicId));
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 4, 5})
    void testReopenOnlyRequestFailsWithoutAnyChangeWhenAnIdUpToTheTargetWasRemoved(int target) {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        drains.drainTo(NAME, topicId, 2, State.SEALED);
        // IDs 4 and 3 are removed while the client believed that it could still reopen them.
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 4, 40L));
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 3, 30L));
        PartitionDrain sealed = drains.drain(topicId, 2);

        if (target == 3) {
            // Partition 2 is retained, so reopening up to three still works.
            assertEquals(List.of("cancel 2"), drains.reopen(NAME, 3));
        } else {
            var result = drains.createPartitionsResult(NAME, target, List.of());
            assertEquals(Errors.INVALID_REPLICA_ASSIGNMENT.code(), result.response().get(0).errorCode());
            assertTrue(result.records().isEmpty());
            assertEquals(sealed, drains.drain(topicId, 2));
            assertEquals(3, drains.retainedCount(topicId));
            assertNotNull(drains.removed(topicId, 3));
        }
    }

    @Test
    void testQuotaIsChargedForReopenedAndCreatedPartitions() {
        drains.createTopic(NAME, 5, 0, 1);
        drains.deletePartitions(NAME, 2);
        AtomicInteger charged = new AtomicInteger();
        ControllerRequestContext context = anonymousContextFor(ApiKeys.CREATE_PARTITIONS,
            ApiKeys.CREATE_PARTITIONS.latestVersion(), charged::addAndGet);

        // Target four reopens two partitions.
        var reopen = drains.replication.createPartitions(context,
            List.of(new CreatePartitionsTopic().setName(NAME).setCount(4).setAssignments(null)));
        assertEquals(Errors.NONE.code(), reopen.response().get(0).errorCode());
        assertEquals(2, charged.get());
        drains.replay(reopen.records());

        // Target seven reopens one partition and creates two.
        var grow = drains.replication.createPartitions(context,
            List.of(new CreatePartitionsTopic().setName(NAME).setCount(7).setAssignments(null)));
        assertEquals(Errors.NONE.code(), grow.response().get(0).errorCode());
        assertEquals(5, charged.get());
        assertEquals(3, grow.records().size());
    }

    @Test
    void testExhaustedQuotaReopensNothing() {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        drains.deletePartitions(NAME, 2);
        var result = drains.replication.createPartitions(
            anonymousContextWithMutationQuotaExceededFor(ApiKeys.CREATE_PARTITIONS),
            List.of(new CreatePartitionsTopic().setName(NAME).setCount(5).setAssignments(null)));
        assertEquals(Errors.THROTTLING_QUOTA_EXCEEDED.code(), result.response().get(0).errorCode());
        assertTrue(result.records().isEmpty());
        assertEquals(List.of(2, 3, 4), drains.drainingIds(topicId));
    }

    @Test
    void testRejectedExpansionCancelsNoDrain() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        drains.drainTo(NAME, topicId, 2, State.SEALED);
        PartitionDrain sealed = drains.drain(topicId, 2);
        // The assignment of the new partition is invalid: wrong replication factor, duplicate and unknown brokers.
        assertEquals(Errors.INVALID_REPLICA_ASSIGNMENT, drains.createPartitionsError(NAME, 4, List.of(List.of(0, 1, 2))));
        assertEquals(Errors.INVALID_REPLICA_ASSIGNMENT, drains.createPartitionsError(NAME, 4, List.of(List.of(1, 1))));
        assertEquals(Errors.INVALID_REPLICA_ASSIGNMENT, drains.createPartitionsError(NAME, 4, List.of(List.of(0, 9))));
        assertEquals(sealed, drains.drain(topicId, 2));
        assertEquals(State.SEALED, drains.state(topicId, 2));
    }

    @Test
    void testReopenThatExceedsTheRecordLimitReopensNothing() {
        PartitionDrainTestContext limited = new PartitionDrainTestContext.Builder().setMaxRecordsPerBatch(20).build();
        Uuid topicId = limited.createTopic(NAME, 5, 0, 1);
        limited.createPartitions(NAME, 15);
        limited.createPartitions(NAME, 23);
        // The drain was started in two requests, each within the limit.
        limited.deletePartitions(NAME, 3);
        limited.deletePartitions(NAME, 1);
        assertEquals(22, limited.drainingIds(topicId).size());

        // Reopening all of them at once needs 22 records. A topic is accepted as a whole or not at all.
        var result = limited.createPartitionsResult(NAME, 23, null);
        assertEquals(Errors.UNKNOWN_SERVER_ERROR.code(), result.response().get(0).errorCode());
        assertTrue(result.records().isEmpty());
        assertEquals(22, limited.drainingIds(topicId).size());

        // The same partitions can be reopened in steps that fit.
        assertEquals(14, limited.reopen(NAME, 15).size());
        assertEquals(8, limited.reopen(NAME, 23).size());
        assertTrue(limited.drainingIds(topicId).isEmpty());
    }

    @Test
    void testReopenOfAPartitionWithoutALeader() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.SEALED);
        drains.ctx.fenceBrokers(0, 1);
        assertEquals(NO_LEADER, drains.partition(topicId, 1).leader);
        // A sealed partition without a leader cannot report its final offset, but it can be reopened.
        assertEquals(List.of("cancel 1"), drains.reopen(NAME, 2));
        assertEquals(State.NOT_DRAINING, drains.state(topicId, 1));
    }

    @ParameterizedTest
    @EnumSource(value = State.class, names = {"WRITE_GRACE", "WRITES_FENCED", "CONFIRMED", "SEALED", "READY_FOR_REMOVAL"})
    void testDrainAfterReopenStartsFromAnEmptyState(State state) {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1);
        drains.drainTo(NAME, topicId, 2, state);
        drains.reopen(NAME, 4);

        long accepted = drains.now();
        List<PartitionDrainingRecord> records = drains.deletePartitions(NAME, 2);
        for (PartitionDrainingRecord record : records) {
            assertEquals(PartitionDrain.start(accepted, GRACE_MS, TIMEOUT_MS), PartitionDrain.fromRecord(record));
        }
        assertEquals(List.of(State.NOT_DRAINING, State.NOT_DRAINING, State.WRITE_GRACE, State.WRITE_GRACE), drains.states(topicId));
        // The new drain passes through every step again.
        assertEquals(List.of(), drains.advance());
        assertEquals(List.of(3, 2), drains.removeDrainingTail(topicId));
    }

    // ---- recreation

    @Test
    void testRecreatedPartitionContinuesWhereTheRemovedOneEnded() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        drains.drainTo(NAME, topicId, 2, State.SEALED);
        // Leadership moved once during the drain, so the removed partition ends at leader epoch 1.
        drains.ctx.fenceBrokers(0);
        drains.ctx.unfenceBrokers(0);
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 5000L));
        assertEquals(new RemovedPartition(5000L, 1), drains.removed(topicId, 2));

        var result = drains.createPartitionsResult(NAME, 3, List.of(List.of(1, 0)));
        assertEquals(Errors.NONE.code(), result.response().get(0).errorCode());
        assertEquals(1, result.records().size());
        assertEquals(3, result.records().get(0).version());
        PartitionRecord record = (PartitionRecord) result.records().get(0).message();
        assertEquals(2, record.partitionId());
        assertEquals(2, record.startLeaderEpoch());
        assertEquals(2, record.leaderEpoch());
        assertEquals(5000L, record.startOffset());
        assertEquals(0, record.partitionEpoch());
        assertEquals(List.of(1, 0), record.replicas());
        drains.replay(result.records());

        PartitionRegistration recreated = drains.partition(topicId, 2);
        assertEquals(2, recreated.startLeaderEpoch);
        assertEquals(2, recreated.leaderEpoch);
        assertEquals(5000L, recreated.startOffset);
        // The values now live in the registration, and the topic no longer lists the ID as removed.
        assertNull(drains.removed(topicId, 2));
        assertEquals(State.NOT_DRAINING, drains.state(topicId, 2));
        drains.assertImageMatchesController(topicId);
    }

    @Test
    void testRecreationOfAnEmptyPartition() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.SEALED);
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 1, 0L));
        drains.createPartitions(NAME, 2);
        // The offsets start at zero again, but the leader epochs still continue above the removed ones.
        assertEquals(0L, drains.partition(topicId, 1).startOffset);
        assertEquals(1, drains.partition(topicId, 1).startLeaderEpoch);
    }

    @Test
    void testRecreatedAndNeverAllocatedIdsInOneRequest() {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        assertEquals(List.of(4, 3), drains.removeTail(NAME, topicId, 3));
        assertEquals(List.of("create 3", "create 4", "create 5", "create 6"), drains.createPartitions(NAME, 7));
        for (int id = 3; id < 5; id++) {
            assertEquals(1, drains.partition(topicId, id).startLeaderEpoch);
            assertEquals(finalOffsetOf(id), drains.partition(topicId, id).startOffset);
            assertNull(drains.removed(topicId, id));
        }
        for (int id = 5; id < 7; id++) {
            assertEquals(0, drains.partition(topicId, id).startLeaderEpoch);
            assertEquals(0L, drains.partition(topicId, id).startOffset);
        }
    }

    @Test
    void testRecreationOfSomeIdsKeepsTheEntriesOfTheOthers() {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        assertEquals(List.of(4, 3, 2), drains.removeTail(NAME, topicId, 2));
        assertEquals(List.of("create 2"), drains.createPartitions(NAME, 3));
        assertNull(drains.removed(topicId, 2));
        assertEquals(new RemovedPartition(finalOffsetOf(3), 0), drains.removed(topicId, 3));
        assertEquals(new RemovedPartition(finalOffsetOf(4), 0), drains.removed(topicId, 4));

        // The other IDs are created later, each from its own entry.
        assertEquals(List.of("create 3", "create 4"), drains.createPartitions(NAME, 5));
        assertEquals(finalOffsetOf(3), drains.partition(topicId, 3).startOffset);
        assertEquals(finalOffsetOf(4), drains.partition(topicId, 4).startOffset);
        assertNull(drains.removed(topicId, 3));
        assertNull(drains.removed(topicId, 4));
    }

    @Test
    void testRecreationWithAutomaticPlacementUsesTheReplicationFactorOfTheTopic() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        assertEquals(List.of(2, 1), drains.removeTail(NAME, topicId, 1));
        drains.createPartitions(NAME, 3);
        for (int id = 1; id < 3; id++) {
            assertEquals(2, drains.partition(topicId, id).replicas.length);
            assertEquals(1, drains.partition(topicId, id).leaderEpoch);
        }
    }

    @Test
    void testPartitionRecordVersionFollowsTheMetadataVersion() {
        drains.createTopic(NAME, 2, 0, 1);
        var current = drains.createPartitionsResult(NAME, 3, null);
        assertEquals(3, current.records().get(0).version());
        assertEquals(0, ((PartitionRecord) current.records().get(0).message()).startLeaderEpoch());

        PartitionDrainTestContext older = new PartitionDrainTestContext.Builder().setMetadataVersion(MetadataVersion.IBP_4_5_IV1).build();
        older.createTopic(NAME, 2, 0, 1);
        var previous = older.createPartitionsResult(NAME, 3, null);
        assertEquals(Errors.NONE.code(), previous.response().get(0).errorCode());
        assertEquals(2, previous.records().get(0).version());
    }

    @ParameterizedTest
    @CsvSource({"IBP_4_5_IV2, 3", "IBP_4_5_IV1, 2", "IBP_4_4_IV2, 2"})
    void testCreateTopicsRecordVersionsFollowTheMetadataVersion(MetadataVersion version, short partitionRecordVersion) {
        PartitionDrainTestContext context = new PartitionDrainTestContext.Builder().setMetadataVersion(version).build();
        CreateTopicsRequestData request = new CreateTopicsRequestData();
        request.topics().add(new CreatableTopic().setName(NAME).setNumPartitions(2).setReplicationFactor((short) 2));
        var result = context.replication.createTopics(anonymousContextFor(ApiKeys.CREATE_TOPICS), request, Set.of(NAME), false);
        assertEquals(Errors.NONE.code(), result.response().topics().find(NAME).errorCode());

        ApiMessageAndVersion topicRecord = result.records().get(0);
        assertInstanceOf(TopicRecord.class, topicRecord.message());
        // A new topic has no removed partitions. Version 1 of the record is never written before the cluster
        // supports partition deletion.
        assertTrue(((TopicRecord) topicRecord.message()).removedPartitions().isEmpty());
        assertTrue(topicRecord.version() <= version.topicRecordVersion());
        result.records().stream().filter(record -> record.message() instanceof PartitionRecord).forEach(record -> {
            assertEquals(partitionRecordVersion, record.version());
            assertEquals(0, ((PartitionRecord) record.message()).startLeaderEpoch());
            assertEquals(0L, ((PartitionRecord) record.message()).startOffset());
        });
    }

    // ---- uncommitted records that are rolled back

    @Test
    void testEveryStepOfTheLifecycleIsRolledBack() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1);
        List<Runnable> steps = List.of(
            () -> drains.deletePartitions(NAME, 2),
            () -> drains.advanceAt(drains.drain(topicId, 3).writeFenceMs()),
            () -> assertEquals(Errors.NONE, drains.confirm(topicId, 3)),
            () -> assertEquals(Errors.NONE, drains.confirm(topicId, 2)),
            () -> drains.advanceAt(drains.drain(topicId, 3).deadlineMs()),
            () -> assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 20L)),
            () -> assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 3, 30L)),
            () -> drains.createPartitions(NAME, 3),
            () -> drains.deletePartitions(NAME, 1),
            () -> drains.reopen(NAME, 2),
            () -> drains.createPartitions(NAME, 6));

        // Take an in-memory snapshot before each step and remember what the controller knew then.
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < steps.size(); i++) {
            drains.ctx.snapshotRegistry.idempotentCreateSnapshot(1000L * (i + 1));
            expected.add(describe(drains, topicId));
            steps.get(i).run();
        }
        assertEquals(6, drains.retainedCount(topicId));

        // A controller that loses leadership reverts to what was committed. Undo the steps one by one.
        for (int i = steps.size() - 1; i >= 0; i--) {
            drains.ctx.snapshotRegistry.revertToSnapshot(1000L * (i + 1));
            assertEquals(expected.get(i), describe(drains, topicId), "state before step " + i);
        }
        assertEquals(4, drains.retainedCount(topicId));
        assertTrue(drains.drainingIds(topicId).isEmpty());
    }

    @Test
    void testRolledBackRemovalRestoresThePartitionAndItsDrain() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        drains.drainTo(NAME, topicId, 2, State.SEALED);
        PartitionRegistration sealedPartition = drains.partition(topicId, 2);
        PartitionDrain sealed = drains.drain(topicId, 2);
        drains.ctx.snapshotRegistry.idempotentCreateSnapshot(1000L);
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 20L));
        drains.createPartitions(NAME, 3);
        assertEquals(1, drains.partition(topicId, 2).startLeaderEpoch);

        drains.ctx.snapshotRegistry.revertToSnapshot(1000L);
        // The original partition is sealed again, and nothing says that it was ever removed.
        assertEquals(sealedPartition, drains.partition(topicId, 2));
        assertEquals(sealed, drains.drain(topicId, 2));
        assertNull(drains.removed(topicId, 2));
        // The next active controller gets the report again and removes the partition, possibly at another offset.
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 2, 21L));
        assertEquals(new RemovedPartition(21L, 0), drains.removed(topicId, 2));
    }

    @Test
    void testRolledBackCancellationRestoresTheRecordThatAConfirmationDependsOn() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        drains.deletePartitions(NAME, 2);
        drains.advanceAt(drains.drain(topicId, 2).writeFenceMs());
        long offsetOfFenceRecord = drains.ctx.lastReplayedOffset();
        drains.ctx.snapshotRegistry.idempotentCreateSnapshot(1000L);

        // An uncommitted reopen and a second drain, whose fence record has a later offset.
        drains.reopen(NAME, 3);
        drains.deletePartitions(NAME, 2);
        drains.advanceAt(drains.drain(topicId, 2).writeFenceMs());
        assertEquals(Errors.INVALID_UPDATE_VERSION,
            drains.sendAs(0, topicId, drains.report(topicId, 2).setMetadataOffset(offsetOfFenceRecord)));

        drains.ctx.snapshotRegistry.revertToSnapshot(1000L);
        assertEquals(Errors.NONE, drains.sendAs(0, topicId, drains.report(topicId, 2).setMetadataOffset(offsetOfFenceRecord)));
        assertEquals(Errors.INVALID_UPDATE_VERSION, drains.sendAs(0, topicId,
            drains.report(topicId, 2).setMetadataOffset(offsetOfFenceRecord - 1)));
    }

    // ---- a controller that starts from a snapshot

    @ParameterizedTest
    @EnumSource(value = State.class, names = {"WRITE_GRACE", "WRITES_FENCED", "CONFIRMED", "SEALED", "READY_FOR_REMOVAL"})
    void testNewControllerRestoresEveryStepFromASnapshot(State state) {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        drains.drainTo(NAME, topicId, 2, state);

        PartitionDrainTestContext restored = restoreFromSnapshot(drains, drains.time);

        // Deadlines, write fences, confirmations, seals and final offsets are all there.
        for (int id = 0; id < 5; id++) {
            assertEquals(drains.partition(topicId, id), restored.partition(topicId, id));
            assertEquals(drains.drain(topicId, id), restored.drain(topicId, id));
        }
        assertEquals(drains.states(topicId), restored.states(topicId));
        assertEquals(drains.replication.numPendingDrainRemovals(), restored.replication.numPendingDrainRemovals());
        restored.assertImageMatchesController(topicId);

        // The new controller takes the drain to its end, without asking again for what is already recorded.
        if (state == State.CONFIRMED) {
            assertEquals(List.of("seal 4", "seal 3", "seal 2"), restored.advanceAt(restored.drain(topicId, 4).deadlineMs()));
        } else if (state == State.SEALED || state == State.READY_FOR_REMOVAL) {
            assertEquals(List.of(), restored.advance());
        }
        assertEquals(List.of(4, 3, 2), restored.removeDrainingTail(topicId));
        assertEquals(2, restored.retainedCount(topicId));
    }

    @Test
    void testNewControllerRemovesARecordedFinalOffsetWithoutAnotherReport() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        drains.drainTo(NAME, topicId, 2, State.SEALED);
        // The final offset was committed, the removal was not.
        drains.replay(List.of(new ApiMessageAndVersion(
            drains.drain(topicId, 2).withFinalOffset(222L).toRecord(topicId, 2), (short) 0)));

        PartitionDrainTestContext restored = restoreFromSnapshot(drains, drains.time);
        assertEquals(State.READY_FOR_REMOVAL, restored.state(topicId, 2));
        assertEquals(List.of("remove 2@222"), restored.advance());
        assertEquals(new RemovedPartition(222L, 0), restored.removed(topicId, 2));
    }

    @Test
    void testNewControllerNeedsANewConfirmationOnlyIfTheEpochChanged() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.CONFIRMED);
        // After the confirmations, the in-sync replicas of partition 2 change.
        drains.ctx.alterPartition(new TopicIdPartition(topicId, 2), 0,
            List.of(new BrokerState().setBrokerId(0).setBrokerEpoch(drains.ctx.currentBrokerEpoch(0))),
            LeaderRecoveryState.RECOVERED);
        assertEquals(List.of(State.NOT_DRAINING, State.CONFIRMED, State.WRITES_FENCED), drains.states(topicId));

        PartitionDrainTestContext restored = restoreFromSnapshot(drains, drains.time);
        assertEquals(List.of(State.NOT_DRAINING, State.CONFIRMED, State.WRITES_FENCED), restored.states(topicId));
        assertEquals(List.of(), restored.advanceAt(restored.drain(topicId, 2).deadlineMs()));
        assertEquals(Errors.NONE, restored.confirm(topicId, 2));
        // Partition 1 kept the confirmation that the snapshot recorded for it.
        assertEquals(List.of("seal 2", "seal 1"), restored.advance());
    }

    @Test
    void testNewControllerKeepsTheListOfRemovedPartitions() {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1);
        drains.deletePartitions(NAME, 2);
        drains.ctx.fenceBrokers(0);
        drains.ctx.unfenceBrokers(0);
        assertEquals(List.of(4, 3, 2), drains.removeDrainingTail(topicId));
        drains.createPartitions(NAME, 3, List.of(List.of(1, 0)));

        PartitionDrainTestContext restored = restoreFromSnapshot(drains, drains.time);
        // The removed partitions are no longer present, so only the topic record can say where they ended.
        assertNull(restored.removed(topicId, 2));
        assertEquals(new RemovedPartition(finalOffsetOf(3), 1), restored.removed(topicId, 3));
        assertEquals(new RemovedPartition(finalOffsetOf(4), 1), restored.removed(topicId, 4));
        assertEquals(2, restored.partition(topicId, 2).startLeaderEpoch);
        assertEquals(finalOffsetOf(2), restored.partition(topicId, 2).startOffset);

        // IDs that are created after the restart continue after the removed data all the same.
        assertEquals(List.of("create 3", "create 4", "create 5"), restored.createPartitions(NAME, 6));
        assertEquals(2, restored.partition(topicId, 3).startLeaderEpoch);
        assertEquals(finalOffsetOf(3), restored.partition(topicId, 3).startOffset);
        assertEquals(finalOffsetOf(4), restored.partition(topicId, 4).startOffset);
        assertEquals(0, restored.partition(topicId, 5).startLeaderEpoch);
        restored.assertImageMatchesController(topicId);
    }

    @Test
    void testConfirmationAfterASnapshotMustCoverTheSnapshot() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.WRITES_FENCED);

        PartitionDrainTestContext restored = restoreFromSnapshot(drains, drains.time);
        // The record that fenced the writes is now part of what the controller loaded. A leader that reports
        // metadata from before it has not necessarily applied the fence.
        assertEquals(Errors.INVALID_UPDATE_VERSION, restored.sendAs(0, topicId, restored.report(topicId, 1).setMetadataOffset(0L)));
        assertEquals(Errors.NONE, restored.confirm(topicId, 1));
    }

    @Test
    void testNewControllerFencesWithItsOwnClockAndTheFullDrainIntervalFollows() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        long accepted = drains.now();
        drains.deletePartitions(NAME, 1);

        // The failover takes the cluster across the planned fence time.
        MockTime later = new MockTime(0, accepted + GRACE_MS + 45_000, 0L);
        PartitionDrainTestContext restored = restoreFromSnapshot(drains, later);
        assertEquals(State.WRITE_GRACE, restored.state(topicId, 1));
        assertEquals(List.of("fence 1"), restored.advance());
        assertEquals(accepted + GRACE_MS + 45_000, restored.drain(topicId, 1).writeFenceMs());
        assertEquals(accepted + GRACE_MS + 45_000 + TIMEOUT_MS, restored.drain(topicId, 1).deadlineMs());
    }

    @Test
    void testNewControllerKeepsTheRecordedFenceTimeAndDeadline() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.CONFIRMED);
        PartitionDrain recorded = drains.drain(topicId, 1);

        // The clock of the new controller is behind that of the old one: the seal is later by the difference.
        MockTime behind = new MockTime(0, drains.now() - 60_000, 0L);
        PartitionDrainTestContext restored = restoreFromSnapshot(drains, behind);
        assertEquals(recorded, restored.drain(topicId, 1));
        assertEquals(List.of(), restored.advanceAt(recorded.deadlineMs() - 1));
        assertEquals(List.of("seal 1"), restored.advanceAt(recorded.deadlineMs()));
        assertEquals(recorded.seal(), restored.drain(topicId, 1));
    }

    @Test
    void testNewControllerAfterTheDeadlineSealsWhatIsConfirmedAndWaitsForTheRest() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1);
        Uuid otherId = drains.createTopic("unconfirmed", 2, 0, 1);
        drains.drainTo(NAME, topicId, 1, State.CONFIRMED);
        drains.deletePartitions("unconfirmed", 1);

        MockTime later = new MockTime(0, drains.now() + 10 * TIMEOUT_MS, 0L);
        PartitionDrainTestContext restored = restoreFromSnapshot(drains, later);
        // The first check seals the confirmed drain and fences the other one, moving its deadline.
        assertEquals(Set.of("seal 1", "fence 1"), Set.copyOf(restored.advance()));
        assertEquals(State.SEALED, restored.state(topicId, 1));
        assertEquals(State.WRITES_FENCED, restored.state(otherId, 1));
        assertEquals(later.milliseconds() + TIMEOUT_MS, restored.drain(otherId, 1).deadlineMs());
        assertEquals(List.of(), restored.advance());
    }

    // ---- metadata versions

    @Test
    void testPeriodicCheckDoesNothingWithoutDrains() {
        PartitionDrainTestContext older = new PartitionDrainTestContext.Builder().setMetadataVersion(MetadataVersion.IBP_4_5_IV1).build();
        Uuid topicId = older.createTopic(NAME, 3, 0, 1);
        var result = older.replication.maybeAdvancePartitionDrains();
        assertTrue(result.records().isEmpty());
        assertFalse(result.response());
        assertEquals(0, older.replication.numPendingDrainRemovals());
        assertEquals(3, older.retainedCount(topicId));
    }

    @Test
    void testReportBelowTheSupportedVersionFindsNothingDraining() {
        PartitionDrainTestContext older = new PartitionDrainTestContext.Builder().setMetadataVersion(MetadataVersion.IBP_4_5_IV1).build();
        Uuid topicId = older.createTopic(NAME, 3, 0, 1);
        assertEquals(Errors.INVALID_REQUEST, older.confirm(topicId, 2));
        assertEquals(Errors.INVALID_REQUEST, older.reportFinalOffset(topicId, 2, 10L));
        assertTrue(older.lastRecords().isEmpty());
        assertEquals(3, older.retainedCount(topicId));
    }

    @Test
    void testCreatePartitionsWorksAsBeforeBelowTheSupportedVersion() {
        PartitionDrainTestContext older = new PartitionDrainTestContext.Builder().setMetadataVersion(MetadataVersion.IBP_4_5_IV1).build();
        Uuid topicId = older.createTopic(NAME, 3, 0, 1);
        assertEquals(Errors.INVALID_PARTITIONS, older.createPartitionsError(NAME, 3, null));
        assertEquals(Errors.INVALID_PARTITIONS, older.createPartitionsError(NAME, 2, null));
        assertEquals(Errors.INVALID_REPLICA_ASSIGNMENT, older.createPartitionsError(NAME, 4, List.of()));
        assertEquals(List.of("create 3", "create 4"), older.createPartitions(NAME, 5));
        assertEquals(0, older.partition(topicId, 4).startLeaderEpoch);
    }

    @Test
    void testMetadataDowngradeCannotDiscardDrainState() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1);
        drains.drainTo(NAME, topicId, 2, State.SEALED);
        var result = drains.ctx.featureControl.updateFeatures(
            Map.of(MetadataVersion.FEATURE_NAME, MetadataVersion.IBP_4_5_IV1.featureLevel()),
            Map.of(MetadataVersion.FEATURE_NAME, FeatureUpdate.UpgradeType.SAFE_DOWNGRADE), false, 0);

        // The version that adds partition deletion changes the metadata format, so a safe downgrade is refused.
        assertEquals(Errors.INVALID_UPDATE_VERSION, result.response().error());
        assertTrue(result.records().isEmpty());
        assertEquals(MetadataVersion.IBP_4_5_IV2, drains.ctx.featureControl.metadataVersionOrThrow());
        assertEquals(List.of(2, 3), drains.drainingIds(topicId));
    }
}
