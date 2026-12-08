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
import org.apache.kafka.common.errors.ThrottlingQuotaExceededException;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.common.message.AlterPartitionReassignmentsRequestData;
import org.apache.kafka.common.message.AlterPartitionReassignmentsRequestData.ReassignablePartition;
import org.apache.kafka.common.message.AlterPartitionReassignmentsRequestData.ReassignableTopic;
import org.apache.kafka.common.message.AlterPartitionReassignmentsResponseData;
import org.apache.kafka.common.message.DeletePartitionsResponseData.DeletePartitionsTopicResult;
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.metadata.RemovePartitionRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.kafka.common.protocol.Errors.NONE;
import static org.apache.kafka.controller.ControllerRequestContextUtil.QUOTA_EXCEEDED_IN_TEST_MSG;
import static org.apache.kafka.controller.ControllerRequestContextUtil.anonymousContextFor;
import static org.apache.kafka.controller.ControllerRequestContextUtil.anonymousContextWithMutationQuotaExceededFor;
import static org.apache.kafka.controller.PartitionDrainTestContext.GRACE_MS;
import static org.apache.kafka.controller.PartitionDrainTestContext.LOG_CLEANUP_POLICY_CONFIG;
import static org.apache.kafka.controller.PartitionDrainTestContext.TIMEOUT_MS;
import static org.apache.kafka.controller.PartitionDrainTestContext.topic;
import static org.apache.kafka.metadata.LeaderConstants.NO_LEADER;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * How the controller answers a DeletePartitions request: which requests it accepts, what it records for an
 * accepted one, and what it charges against the mutation quota. Also covers what replaying a removal does to
 * the controller's bookkeeping of the remaining partitions.
 */
@Timeout(40)
public class DeletePartitionsTest {
    private static final String NAME = "foo";

    private final PartitionDrainTestContext drains = new PartitionDrainTestContext();

    private static ControllerRequestContext countingContext(AtomicInteger charged) {
        return anonymousContextFor(ApiKeys.DELETE_PARTITIONS, ApiKeys.DELETE_PARTITIONS.latestVersion(), charged::addAndGet);
    }

    private static List<Integer> partitionIds(List<ApiMessageAndVersion> records) {
        return records.stream().map(record -> ((PartitionDrainingRecord) record.message()).partitionId()).toList();
    }

    // ---- an accepted request

    @Test
    public void testDeletePartitionsStartsTheWriteGracePeriod() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1, 2);
        PartitionRegistration before = drains.partition(topicId, 3);
        long now = drains.now();

        var result = drains.deletePartitionsResult(topic(NAME, 2));

        assertEquals(1, result.response().size());
        assertEquals(NAME, result.response().get(0).name());
        assertEquals(NONE.code(), result.response().get(0).errorCode());
        assertNull(result.response().get(0).errorMessage());
        assertTrue(result.isAtomic());
        // One record for each partition at or above the count, in ID order.
        assertEquals(List.of(2, 3), partitionIds(result.records()));
        for (ApiMessageAndVersion record : result.records()) {
            assertEquals(0, record.version());
            PartitionDrainingRecord draining = (PartitionDrainingRecord) record.message();
            assertEquals(topicId, draining.topicId());
            assertEquals(now + GRACE_MS, draining.writeFenceMs());
            assertEquals(now + GRACE_MS + TIMEOUT_MS, draining.deadlineMs());
            assertFalse(draining.writesFenced());
            assertEquals(PartitionDrain.NO_CONFIRMATION, draining.confirmedPartitionEpoch());
            assertFalse(draining.sealed());
            assertEquals(PartitionDrain.NO_FINAL_OFFSET, draining.finalOffset());
        }

        // Nothing changes before the records are replayed.
        assertNull(drains.drain(topicId, 3));
        drains.replay(result.records());
        // The partitions are draining, not removed, and their registrations are untouched.
        assertEquals(List.of(State.NOT_DRAINING, State.NOT_DRAINING, State.WRITE_GRACE, State.WRITE_GRACE), drains.states(topicId));
        assertEquals(before, drains.partition(topicId, 3));
        assertNull(drains.removed(topicId, 3));
        drains.assertImageMatchesController(topicId);
    }

    @Test
    public void testAcceptanceRemovesNothing() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1, 2);
        drains.deletePartitions(NAME, 1);
        assertEquals(4, drains.retainedCount(topicId));
        // The periodic check has nothing to do while the grace period lasts.
        assertEquals(List.of(), drains.advance());
        assertEquals(0, drains.replication.numPendingDrainRemovals());
    }

    @Test
    public void testEmptyRequestWritesNothing() {
        drains.createTopic(NAME, 4, 0, 1, 2);
        var result = drains.deletePartitionsResult();
        assertTrue(result.response().isEmpty());
        assertTrue(result.records().isEmpty());
    }

    @Test
    public void testDeletePartitionsUnknownTopic() {
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, drains.deletePartitionsError("nonexistent", 1));
    }

    @Test
    public void testDeletedTopicIsUnknown() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1, 2);
        drains.ctx.deleteTopic(anonymousContextFor(ApiKeys.DELETE_TOPICS), topicId);
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, drains.deletePartitionsError(NAME, 2));
    }

    @Test
    public void testTopicsOfOneRequestAreAnsweredIndependently() {
        Uuid fooId = drains.createTopic(NAME, 4, 0, 1, 2);
        Uuid barId = drains.createTopic("bar", 3, 0, 1, 2);
        drains.createTopic("baz", 2, 0, 1, 2);

        var result = drains.deletePartitionsResult(
            topic(NAME, 3), topic("missing", 1), topic("baz", 2), topic(Topic.GROUP_METADATA_TOPIC_NAME, 1), topic("bar", 1));

        assertEquals(List.of(NAME, "missing", "baz", Topic.GROUP_METADATA_TOPIC_NAME, "bar"),
            result.response().stream().map(DeletePartitionsTopicResult::name).toList());
        assertEquals(List.of(NONE, Errors.UNKNOWN_TOPIC_OR_PARTITION, Errors.INVALID_PARTITIONS, Errors.INVALID_TOPIC_EXCEPTION, NONE),
            result.response().stream().map(topicResult -> Errors.forCode(topicResult.errorCode())).toList());
        // Only the accepted topics have records, and each of them has all of its records.
        assertEquals(List.of(new TopicIdPartition(fooId, 3), new TopicIdPartition(barId, 1), new TopicIdPartition(barId, 2)),
            result.records().stream().map(record -> (PartitionDrainingRecord) record.message())
                .map(record -> new TopicIdPartition(record.topicId(), record.partitionId())).toList());
    }

    @Test
    public void testDrainsOfDifferentTopicsAreIndependent() {
        Uuid fooId = drains.createTopic(NAME, 4, 0, 1, 2);
        Uuid barId = drains.createTopic("bar", 3, 0, 1, 2);
        drains.deletePartitions(NAME, 2);
        drains.time.sleep(1000);
        drains.deletePartitions("bar", 1);
        assertEquals(drains.drain(fooId, 3).writeFenceMs() + 1000, drains.drain(barId, 2).writeFenceMs());
        assertEquals(List.of(2, 3), drains.drainingIds(fooId));
        assertEquals(List.of(1, 2), drains.drainingIds(barId));
    }

    // ---- the count

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 4})
    public void testCountBelowTheActiveCountIsAccepted(int count) {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1, 2);
        List<PartitionDrainingRecord> records = drains.deletePartitions(NAME, count);
        assertEquals(IntStream.range(count, 5).boxed().toList(), records.stream().map(PartitionDrainingRecord::partitionId).toList());
        assertEquals(IntStream.range(count, 5).boxed().toList(), drains.drainingIds(topicId));
        assertEquals(5, drains.retainedCount(topicId));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1, -100, Integer.MIN_VALUE})
    public void testCountMustLeaveAtLeastOnePartition(int count) {
        drains.createTopic(NAME, 5, 0, 1, 2);
        assertEquals(Errors.INVALID_PARTITIONS, drains.deletePartitionsError(NAME, count));
    }

    @ParameterizedTest
    @ValueSource(ints = {5, 6, 100, Integer.MAX_VALUE})
    public void testCountMustBeADecrease(int count) {
        drains.createTopic(NAME, 5, 0, 1, 2);
        assertEquals(Errors.INVALID_PARTITIONS, drains.deletePartitionsError(NAME, count));
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 0, 1, 2})
    public void testTopicWithOnePartitionCannotShrink(int count) {
        drains.createTopic(NAME, 1, 0, 1, 2);
        assertEquals(Errors.INVALID_PARTITIONS, drains.deletePartitionsError(NAME, count));
    }

    /**
     * Every row of the count rules for a topic with five retained partitions of which IDs 3 and 4 are draining:
     * the active count is 3 and the retained count is 5.
     */
    @ParameterizedTest
    @CsvSource({
        "-1, INVALID_PARTITIONS",
        "0, INVALID_PARTITIONS",
        "1, NONE",
        "2, NONE",
        "3, NONE",
        "4, INVALID_PARTITIONS",
        "5, INVALID_PARTITIONS",
        "6, INVALID_PARTITIONS"
    })
    public void testCountRulesForADrainingTopic(int count, Errors expected) {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1, 2);
        drains.deletePartitions(NAME, 3);
        PartitionDrain existing = drains.drain(topicId, 3);

        var result = drains.deletePartitionsResult(topic(NAME, count));

        assertEquals(expected, Errors.forCode(result.response().get(0).errorCode()));
        // Only a count below the active count adds partitions to the drain.
        assertEquals(count >= 1 && count < 3 ? IntStream.range(count, 3).boxed().toList() : List.of(), partitionIds(result.records()));
        drains.replay(result.records());
        assertEquals(existing, drains.drain(topicId, 3));
        assertEquals(existing, drains.drain(topicId, 4));
    }

    @Test
    public void testCountBetweenTheActiveAndTheRetainedCountNamesCreatePartitions() {
        drains.createTopic(NAME, 5, 0, 1, 2);
        drains.deletePartitions(NAME, 2);
        var result = drains.deletePartitionsResult(topic(NAME, 4));
        assertEquals(Errors.INVALID_PARTITIONS.code(), result.response().get(0).errorCode());
        // The request would reopen partitions 2 and 3, which is what CreatePartitions does.
        assertTrue(result.response().get(0).errorMessage().contains("CreatePartitions"), result.response().get(0).errorMessage());
        assertTrue(result.records().isEmpty());
    }

    @Test
    public void testCountRulesFollowTheDrainAsItCompletes() {
        Uuid topicId = drains.createImmediateTopic(NAME, 5, 0, 1);
        drains.deletePartitions(NAME, 3);
        // In progress: the request names the target that the drain already has.
        assertEquals(NONE.code(), drains.deletePartitionsResult(topic(NAME, 3)).response().get(0).errorCode());

        assertEquals(List.of(4, 3), drains.removeTail(NAME, topicId, 3));
        // Completed: the topic has no partition at or above the count any more.
        assertEquals(Errors.INVALID_PARTITIONS, drains.deletePartitionsError(NAME, 3));
        assertEquals(Errors.INVALID_PARTITIONS, drains.deletePartitionsError(NAME, 5));
        assertEquals(List.of(2), drains.deletePartitions(NAME, 2).stream().map(PartitionDrainingRecord::partitionId).toList());
    }

    @Test
    public void testCountRulesCountOnlyRetainedPartitionsAfterPartialRemoval() {
        Uuid topicId = drains.createImmediateTopic(NAME, 6, 0, 1);
        drains.drainTo(NAME, topicId, 2, State.SEALED);
        // IDs 5 and 4 are removed; 3 and 2 stay sealed. Retained count 4, active count 2.
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 5, 50L));
        assertEquals(Errors.NONE, drains.reportFinalOffset(topicId, 4, 40L));
        assertEquals(4, drains.retainedCount(topicId));

        assertEquals(Errors.INVALID_PARTITIONS, drains.deletePartitionsError(NAME, 4));
        assertEquals(Errors.INVALID_PARTITIONS, drains.deletePartitionsError(NAME, 3));
        assertTrue(drains.deletePartitions(NAME, 2).isEmpty());
        assertEquals(List.of(1), drains.deletePartitions(NAME, 1).stream().map(PartitionDrainingRecord::partitionId).toList());
    }

    @Test
    public void testDrainingPartitionBelowAnActiveOneIsRejectedWithoutRecords() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1, 2);
        // The controller never drains anything but a tail. Should the metadata ever say otherwise, a request
        // must not build on it.
        drains.replication.replay(PartitionDrain.start(drains.now(), GRACE_MS, TIMEOUT_MS).toRecord(topicId, 1));
        assertEquals(Errors.INVALID_PARTITIONS, drains.deletePartitionsError(NAME, 2));
        assertEquals(Errors.INVALID_PARTITIONS, drains.deletePartitionsError(NAME, 1));
        assertEquals(List.of(1), drains.drainingIds(topicId));
    }

    // ---- a repeated request

    @Test
    public void testRepeatedRequestSucceedsWithoutRecordsOrQuotaCharge() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1, 2);
        AtomicInteger charged = new AtomicInteger();
        var first = drains.replication.deletePartitions(countingContext(charged), List.of(topic(NAME, 2)));
        drains.replay(first.records());
        assertEquals(2, charged.get());
        PartitionDrain accepted = drains.drain(topicId, 3);

        // The response of the first request was lost and the client sends it again, a little later.
        drains.time.sleep(5000);
        var retry = drains.replication.deletePartitions(countingContext(charged), List.of(topic(NAME, 2)));
        assertEquals(NONE.code(), retry.response().get(0).errorCode());
        assertNull(retry.response().get(0).errorMessage());
        assertTrue(retry.records().isEmpty());
        assertEquals(2, charged.get(), "A repeated request must not be charged against the mutation quota");
        assertEquals(accepted, drains.drain(topicId, 3));
    }

    @Test
    public void testRepeatedRequestSucceedsWhenTheQuotaIsExhausted() {
        drains.createTopic(NAME, 4, 0, 1, 2);
        drains.deletePartitions(NAME, 2);
        var retry = drains.replication.deletePartitions(
            anonymousContextWithMutationQuotaExceededFor(ApiKeys.DELETE_PARTITIONS), List.of(topic(NAME, 2)));
        assertEquals(NONE.code(), retry.response().get(0).errorCode());
        assertTrue(retry.records().isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = State.class, names = {"WRITE_GRACE", "WRITES_FENCED", "CONFIRMED", "SEALED", "READY_FOR_REMOVAL"})
    public void testRepeatedRequestSucceedsAtEveryStepOfTheDrain(State state) {
        Uuid topicId = drains.createTopic(NAME, 5, 0, 1, 2);
        drains.drainTo(NAME, topicId, 2, state);
        List<PartitionDrain> before = List.of(drains.drain(topicId, 2), drains.drain(topicId, 3), drains.drain(topicId, 4));

        assertTrue(drains.deletePartitions(NAME, 2).isEmpty());
        assertEquals(before, List.of(drains.drain(topicId, 2), drains.drain(topicId, 3), drains.drain(topicId, 4)));
    }

    // ---- extending a drain

    @Test
    public void testLowerCountExtendsTheDrainWithItsOwnTimes() {
        Uuid topicId = drains.createTopic(NAME, 10, 0, 1, 2);
        long firstAccepted = drains.now();
        drains.deletePartitions(NAME, 7);
        drains.time.sleep(90_000);
        long secondAccepted = drains.now();

        AtomicInteger charged = new AtomicInteger();
        var result = drains.replication.deletePartitions(countingContext(charged), List.of(topic(NAME, 5)));
        assertEquals(NONE.code(), result.response().get(0).errorCode());
        // No record is written for the partitions that are already draining, and the quota is charged for the
        // added ones only.
        assertEquals(List.of(5, 6), partitionIds(result.records()));
        assertEquals(2, charged.get());
        drains.replay(result.records());

        for (int id = 7; id < 10; id++) {
            assertEquals(firstAccepted + GRACE_MS, drains.drain(topicId, id).writeFenceMs());
            assertEquals(firstAccepted + GRACE_MS + TIMEOUT_MS, drains.drain(topicId, id).deadlineMs());
        }
        for (int id = 5; id < 7; id++) {
            assertEquals(secondAccepted + GRACE_MS, drains.drain(topicId, id).writeFenceMs());
            assertEquals(secondAccepted + GRACE_MS + TIMEOUT_MS, drains.drain(topicId, id).deadlineMs());
        }
        assertEquals(List.of(5, 6, 7, 8, 9), drains.drainingIds(topicId));
        drains.assertImageMatchesController(topicId);
    }

    @Test
    public void testExtensionReadsTheConfigurationWhenItIsAccepted() {
        Uuid topicId = drains.createTopic(NAME, 6, 0, 1, 2);
        drains.deletePartitions(NAME, 4);
        PartitionDrain first = drains.drain(topicId, 5);

        drains.setTopicConfig(NAME, TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "1000");
        drains.setTopicConfig(NAME, TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "2000");
        long now = drains.now();
        drains.deletePartitions(NAME, 2);

        // The drain that is already recorded is unaffected by the configuration change.
        assertEquals(first, drains.drain(topicId, 5));
        assertEquals(first, drains.drain(topicId, 4));
        assertEquals(now + 1000, drains.drain(topicId, 3).writeFenceMs());
        assertEquals(now + 3000, drains.drain(topicId, 2).deadlineMs());
    }

    @ParameterizedTest
    @EnumSource(value = State.class, names = {"WRITE_GRACE", "WRITES_FENCED", "CONFIRMED", "SEALED", "READY_FOR_REMOVAL"})
    public void testExtensionLeavesDrainsAtEveryStepUnchanged(State state) {
        Uuid topicId = drains.createTopic(NAME, 6, 0, 1, 2);
        drains.drainTo(NAME, topicId, 3, state);
        List<PartitionDrain> before = List.of(drains.drain(topicId, 3), drains.drain(topicId, 4), drains.drain(topicId, 5));
        List<State> statesBefore = drains.states(topicId).subList(3, 6);

        long now = drains.now();
        List<PartitionDrainingRecord> added = drains.deletePartitions(NAME, 1);

        assertEquals(List.of(1, 2), added.stream().map(PartitionDrainingRecord::partitionId).toList());
        assertEquals(before, List.of(drains.drain(topicId, 3), drains.drain(topicId, 4), drains.drain(topicId, 5)));
        assertEquals(statesBefore, drains.states(topicId).subList(3, 6));
        // The added partitions start at the beginning, whatever step the others have reached.
        assertEquals(List.of(State.NOT_DRAINING, State.WRITE_GRACE, State.WRITE_GRACE), drains.states(topicId).subList(0, 3));
        assertEquals(now + GRACE_MS, drains.drain(topicId, 1).writeFenceMs());
        assertFalse(drains.drain(topicId, 2).writesFenced());
        drains.assertImageMatchesController(topicId);
    }

    @Test
    public void testDrainCanBeExtendedDownToOnePartition() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1, 2);
        drains.deletePartitions(NAME, 3);
        drains.deletePartitions(NAME, 2);
        drains.deletePartitions(NAME, 1);
        assertEquals(List.of(1, 2, 3), drains.drainingIds(topicId));
        assertEquals(Errors.INVALID_PARTITIONS, drains.deletePartitionsError(NAME, 0));
        assertTrue(drains.deletePartitions(NAME, 1).isEmpty());
    }

    // ---- write grace period and drain interval

    @Test
    public void testZeroGraceFencesInTheAcceptingRecord() {
        Uuid topicId = drains.createTopic(NAME, 3, Map.of(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0"), 0, 1, 2);
        long now = drains.now();
        PartitionDrainingRecord record = drains.deletePartitions(NAME, 2).get(0);
        assertTrue(record.writesFenced());
        assertEquals(now, record.writeFenceMs());
        assertEquals(now + TIMEOUT_MS, record.deadlineMs());
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 2));
        // The leader can confirm at once: the record that fences the writes is the accepting record.
        assertEquals(Errors.NONE, drains.confirm(topicId, 2));
    }

    @Test
    public void testZeroTimeoutMakesTheDeadlineTheFenceTime() {
        Uuid topicId = drains.createTopic(NAME, 3, Map.of(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0"), 0, 1, 2);
        long now = drains.now();
        PartitionDrainingRecord record = drains.deletePartitions(NAME, 2).get(0);
        assertFalse(record.writesFenced());
        assertEquals(now + GRACE_MS, record.writeFenceMs());
        assertEquals(now + GRACE_MS, record.deadlineMs());
        assertEquals(State.WRITE_GRACE, drains.state(topicId, 2));
    }

    @Test
    public void testZeroGraceAndZeroTimeout() {
        Uuid topicId = drains.createImmediateTopic(NAME, 3, 0, 1, 2);
        long now = drains.now();
        PartitionDrainingRecord record = drains.deletePartitions(NAME, 2).get(0);
        assertTrue(record.writesFenced());
        assertEquals(now, record.writeFenceMs());
        assertEquals(now, record.deadlineMs());
        // Even so, nothing is removed without the leader's confirmation.
        assertEquals(List.of(), drains.advance());
        assertEquals(State.WRITES_FENCED, drains.state(topicId, 2));
    }

    @ParameterizedTest
    @CsvSource({
        "0, 0",
        "0, 1",
        "1, 0",
        "1, 1",
        "1000, 86400000",
        "600000, 3600000",
        "0, 9223372036854775807",
        "9223372036854775807, 0",
        "9223372036854775807, 9223372036854775807",
        "9223372036854775806, 5",
        "5, 9223372036854775806"
    })
    public void testFenceTimeAndDeadlineAreConsecutiveForEveryCombination(long graceMs, long timeoutMs) {
        Uuid topicId = drains.createTopic(NAME, 2, Map.of(
            TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, Long.toString(graceMs),
            TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, Long.toString(timeoutMs)), 0, 1, 2);
        long now = drains.now();
        PartitionDrainingRecord record = drains.deletePartitions(NAME, 1).get(0);

        long expectedFence = graceMs > Long.MAX_VALUE - now ? Long.MAX_VALUE : now + graceMs;
        long expectedDeadline = timeoutMs > Long.MAX_VALUE - expectedFence ? Long.MAX_VALUE : expectedFence + timeoutMs;
        assertEquals(expectedFence, record.writeFenceMs());
        assertEquals(expectedDeadline, record.deadlineMs());
        assertEquals(graceMs == 0, record.writesFenced());
        // A saturated time never turns into the negative value that cancels a drain.
        assertTrue(PartitionDrain.isDrain(record));
        assertEquals(List.of(1), drains.drainingIds(topicId));
    }

    @Test
    public void testSaturatedGracePeriodKeepsThePartitionWritableUntilItIsReopened() {
        Uuid topicId = drains.createTopic(NAME, 2,
            Map.of(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, Long.toString(Long.MAX_VALUE)), 0, 1, 2);
        drains.deletePartitions(NAME, 1);
        assertEquals(Long.MAX_VALUE, drains.drain(topicId, 1).writeFenceMs());
        assertEquals(Long.MAX_VALUE, drains.drain(topicId, 1).deadlineMs());
        drains.time.sleep(1_000_000_000_000L);
        assertEquals(List.of(), drains.advance());
        assertEquals(State.WRITE_GRACE, drains.state(topicId, 1));
        assertEquals(List.of("cancel 1"), drains.reopen(NAME, 2));
        assertEquals(State.NOT_DRAINING, drains.state(topicId, 1));
    }

    @Test
    public void testSaturatedDeadlineKeepsAFencedPartitionUntilItIsReopened() {
        Uuid topicId = drains.createTopic(NAME, 2, Map.of(
            TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0",
            TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, Long.toString(Long.MAX_VALUE)), 0, 1, 2);
        drains.deletePartitions(NAME, 1);
        assertEquals(Errors.NONE, drains.confirm(topicId, 1));
        drains.time.sleep(1_000_000_000_000L);
        assertEquals(List.of(), drains.advance());
        assertEquals(State.CONFIRMED, drains.state(topicId, 1));
        assertEquals(0, drains.replication.numPendingDrainRemovals());
        assertEquals(List.of("cancel 1"), drains.reopen(NAME, 2));
    }

    // ---- where the two intervals come from

    @Test
    public void testIntervalsDefaultToTheBuiltInValues() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1, 2);
        long now = drains.now();
        drains.deletePartitions(NAME, 1);
        assertEquals(600_000L, drains.drain(topicId, 1).writeFenceMs() - now);
        assertEquals(3_600_000L, drains.drain(topicId, 1).deadlineMs() - drains.drain(topicId, 1).writeFenceMs());
    }

    /**
     * The controller resolves each interval from the topic's own setting, the dynamic setting of its own node,
     * the dynamic cluster-wide default, its static configuration and the built-in default, in that order.
     * Each level is given a distinct value, and the levels are removed from the top.
     */
    @ParameterizedTest
    @ValueSource(strings = {TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG})
    public void testIntervalResolutionOrder(String config) {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder().setStaticConfig(config, "4000").build();
        Uuid topicId = drains.createTopic(NAME, 6, Map.of(config, "1000"), 0, 1, 2);
        // The node of this controller is 0. The setting of another node must never be used.
        drains.setNodeConfig("0", config, "2000");
        drains.setNodeConfig("1", config, "7000");
        drains.setNodeConfig("", config, "3000");

        long[] expected = {1000, 2000, 3000, 4000};
        Runnable[] removeLevel = {
            () -> drains.setTopicConfig(NAME, config, null),
            () -> drains.setNodeConfig("0", config, null),
            () -> drains.setNodeConfig("", config, null),
            () -> { }
        };
        for (int level = 0; level < expected.length; level++) {
            long now = drains.now();
            int partitionId = 5 - level;
            drains.deletePartitions(NAME, partitionId);
            PartitionDrain drain = drains.drain(topicId, partitionId);
            long actual = config.equals(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG) ?
                drain.writeFenceMs() - now : drain.deadlineMs() - drain.writeFenceMs();
            assertEquals(expected[level], actual, "level " + level);
            removeLevel[level].run();
        }
    }

    @Test
    public void testStaticControllerConfigurationAppliesToTopicsWithoutAnOverride() {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder()
            .setStaticConfig(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, 5000L)
            .setStaticConfig(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, 0L)
            .build();
        Uuid plainId = drains.createTopic(NAME, 2, 0, 1, 2);
        Uuid overriddenId = drains.createTopic("bar", 2, Map.of(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "70"), 0, 1, 2);
        long now = drains.now();
        drains.deletePartitions(NAME, 1);
        drains.deletePartitions("bar", 1);
        assertEquals(now + 5000, drains.drain(plainId, 1).writeFenceMs());
        assertEquals(now + 5000, drains.drain(plainId, 1).deadlineMs());
        // One interval from the topic, the other from the controller.
        assertEquals(now + 5000, drains.drain(overriddenId, 1).writeFenceMs());
        assertEquals(now + 5070, drains.drain(overriddenId, 1).deadlineMs());
    }

    @Test
    public void testDynamicClusterDefaultOfZeroFencesAtOnce() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1, 2);
        drains.setNodeConfig("", TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0");
        drains.deletePartitions(NAME, 1);
        assertTrue(drains.drain(topicId, 1).writesFenced());
    }

    @Test
    public void testConfigurationChangeAfterAcceptanceDoesNotMoveTheDrain() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1, 2);
        drains.deletePartitions(NAME, 1);
        PartitionDrain accepted = drains.drain(topicId, 1);

        drains.setTopicConfig(NAME, TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0");
        drains.setTopicConfig(NAME, TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0");
        assertEquals(accepted, drains.drain(topicId, 1));
        assertEquals(List.of(), drains.advance());
        assertEquals(State.WRITE_GRACE, drains.state(topicId, 1));
        // The fence is recorded at the time that the accepting request planned.
        assertEquals(List.of(), drains.advanceAt(accepted.writeFenceMs() - 1));
        assertEquals(List.of("fence 1"), drains.advanceAt(accepted.writeFenceMs()));
        assertEquals(accepted.deadlineMs(), drains.drain(topicId, 1).deadlineMs());
    }

    @Test
    public void testReopenAndDrainAgainUsesTheNewConfiguration() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1, 2);
        drains.deletePartitions(NAME, 1);
        drains.setTopicConfig(NAME, TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "50");
        drains.setTopicConfig(NAME, TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "60");
        // To change the times of a drain, the partitions are reopened and the drain is started again.
        drains.reopen(NAME, 2);
        long now = drains.now();
        drains.deletePartitions(NAME, 1);
        assertEquals(now + 50, drains.drain(topicId, 1).writeFenceMs());
        assertEquals(now + 110, drains.drain(topicId, 1).deadlineMs());
    }

    // ---- topics that cannot shrink

    @ParameterizedTest
    @ValueSource(strings = {
        Topic.GROUP_METADATA_TOPIC_NAME,
        Topic.TRANSACTION_STATE_TOPIC_NAME,
        Topic.SHARE_GROUP_STATE_TOPIC_NAME,
        Topic.MIRROR_STATE_TOPIC_NAME,
        "__remote_log_metadata"
    })
    public void testProtectedTopicIsRejected(String name) {
        Uuid topicId = drains.createTopic(name, 4, 0, 1, 2);
        assertEquals(Errors.INVALID_TOPIC_EXCEPTION, drains.deletePartitionsError(name, 2));
        // AllowCompacted is about the cleanup policy and does not lift this protection.
        assertEquals(Errors.INVALID_TOPIC_EXCEPTION, drains.deletePartitionsError(topic(name, 2).setAllowCompacted(true)));
        // Not even a count that is invalid anyway is reported as such.
        assertEquals(Errors.INVALID_TOPIC_EXCEPTION, drains.deletePartitionsError(name, 0));
        assertTrue(drains.drainingIds(topicId).isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {
        Topic.GROUP_METADATA_TOPIC_NAME,
        Topic.TRANSACTION_STATE_TOPIC_NAME,
        Topic.SHARE_GROUP_STATE_TOPIC_NAME,
        "__remote_log_metadata"
    })
    public void testProtectedTopicIsRejectedEvenIfItDoesNotExist(String name) {
        assertEquals(Errors.INVALID_TOPIC_EXCEPTION, drains.deletePartitionsError(name, 2));
    }

    @ParameterizedTest
    @ValueSource(strings = {"__consumer_offsets_copy", "consumer_offsets", "__remote_log_metadata2", "my__remote_log_metadata", "__foo"})
    public void testTopicWithASimilarNameIsNotProtected(String name) {
        Uuid topicId = drains.createTopic(name, 4, 0, 1, 2);
        drains.deletePartitions(name, 2);
        assertEquals(List.of(2, 3), drains.drainingIds(topicId));
    }

    @Test
    public void testProtectedTopicNames() {
        assertTrue(ReplicationControlManager.isProtectedFromPartitionDeletion("__consumer_offsets"));
        assertTrue(ReplicationControlManager.isProtectedFromPartitionDeletion("__transaction_state"));
        assertTrue(ReplicationControlManager.isProtectedFromPartitionDeletion("__share_group_state"));
        assertTrue(ReplicationControlManager.isProtectedFromPartitionDeletion("__remote_log_metadata"));
        assertEquals("__remote_log_metadata", ReplicationControlManager.REMOTE_LOG_METADATA_TOPIC_NAME);
        assertFalse(ReplicationControlManager.isProtectedFromPartitionDeletion("foo"));
        assertFalse(ReplicationControlManager.isProtectedFromPartitionDeletion(""));
    }

    // ---- compacted topics

    @ParameterizedTest
    @ValueSource(strings = {"compact", "compact,delete", "delete,compact"})
    public void testCompactedTopicIsRejectedUnlessAllowed(String cleanupPolicy) {
        Uuid topicId = drains.createTopic(NAME, 4, Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, cleanupPolicy), 0, 1, 2);

        var result = drains.deletePartitionsResult(topic(NAME, 2));
        assertEquals(Errors.INVALID_REQUEST.code(), result.response().get(0).errorCode());
        assertTrue(result.response().get(0).errorMessage().contains("AllowCompacted"), result.response().get(0).errorMessage());
        assertTrue(result.records().isEmpty());
        assertEquals(Errors.INVALID_REQUEST, drains.deletePartitionsError(topic(NAME, 2).setAllowCompacted(false)));
        assertTrue(drains.drainingIds(topicId).isEmpty());

        List<PartitionDrainingRecord> records = drains.deletePartitions(topic(NAME, 2).setAllowCompacted(true));
        assertEquals(List.of(2, 3), records.stream().map(PartitionDrainingRecord::partitionId).toList());
        assertEquals(List.of(2, 3), drains.drainingIds(topicId));
    }

    @ParameterizedTest
    @ValueSource(strings = {"compact, delete", "delete, compact", " compact", "delete ,compact"})
    public void testCompactedTopicIsRecognizedWhenThePolicyListHasSpaces(String cleanupPolicy) {
        // A list configuration is parsed with the whitespace around its commas removed, so these values are
        // valid and the log is compacted.
        drains.createTopic(NAME, 4, Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, cleanupPolicy), 0, 1, 2);
        assertEquals(Errors.INVALID_REQUEST, drains.deletePartitionsError(NAME, 2));
    }

    @Test
    public void testAllowCompactedHasNoEffectOnATopicThatIsNotCompacted() {
        Uuid topicId = drains.createTopic(NAME, 4, Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, "delete"), 0, 1, 2);
        drains.deletePartitions(topic(NAME, 3).setAllowCompacted(true));
        drains.deletePartitions(topic(NAME, 2).setAllowCompacted(false));
        assertEquals(List.of(2, 3), drains.drainingIds(topicId));
    }

    @Test
    public void testTopicWithoutACleanupPolicyIsNotCompactedByDefault() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1, 2);
        drains.deletePartitions(NAME, 2);
        assertEquals(List.of(2, 3), drains.drainingIds(topicId));
    }

    @Test
    public void testStaticBrokerLevelCleanupPolicyAppliesToTopicsWithoutAnOverride() {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder()
            .setStaticConfig(LOG_CLEANUP_POLICY_CONFIG, "compact").build();
        drains.createTopic(NAME, 4, 0, 1, 2);
        Uuid overriddenId = drains.createTopic("bar", 4, Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, "delete"), 0, 1, 2);

        assertEquals(Errors.INVALID_REQUEST, drains.deletePartitionsError(NAME, 2));
        drains.deletePartitions(topic(NAME, 2).setAllowCompacted(true));
        // The topic's own setting wins over the broker-level default.
        drains.deletePartitions("bar", 2);
        assertEquals(List.of(2, 3), drains.drainingIds(overriddenId));
    }

    @Test
    public void testStaticBrokerLevelCleanupPolicyGivenAsAList() {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder()
            .setStaticConfig(LOG_CLEANUP_POLICY_CONFIG, List.of("compact", "delete")).build();
        drains.createTopic(NAME, 4, 0, 1, 2);
        assertEquals(Errors.INVALID_REQUEST, drains.deletePartitionsError(NAME, 2));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "0"})
    public void testDynamicBrokerLevelCleanupPolicyAppliesToTopicsWithoutAnOverride(String node) {
        drains.createTopic(NAME, 4, 0, 1, 2);
        drains.setNodeConfig(node, LOG_CLEANUP_POLICY_CONFIG, "compact");
        assertEquals(Errors.INVALID_REQUEST, drains.deletePartitionsError(NAME, 2));
        // Removing the dynamic default makes the topic a plain one again.
        drains.setNodeConfig(node, LOG_CLEANUP_POLICY_CONFIG, null);
        drains.deletePartitions(NAME, 2);
    }

    @Test
    public void testDynamicCleanupPolicyOfAnotherNodeIsIgnored() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1, 2);
        drains.setNodeConfig("1", LOG_CLEANUP_POLICY_CONFIG, "compact");
        drains.deletePartitions(NAME, 2);
        assertEquals(List.of(2, 3), drains.drainingIds(topicId));
    }

    @Test
    public void testTopicOverrideToCompactWinsOverADeleteDefault() {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder()
            .setStaticConfig(LOG_CLEANUP_POLICY_CONFIG, "delete").build();
        drains.createTopic(NAME, 4, Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, "compact"), 0, 1, 2);
        assertEquals(Errors.INVALID_REQUEST, drains.deletePartitionsError(NAME, 2));
    }

    @Test
    public void testCleanupPolicyChangeAfterAcceptanceDoesNotAffectTheDrain() {
        Uuid topicId = drains.createImmediateTopic(NAME, 3, 0, 1);
        drains.deletePartitions(NAME, 2);
        drains.setTopicConfig(NAME, TopicConfig.CLEANUP_POLICY_CONFIG, "compact");
        // The drain that was accepted goes on to removal.
        assertEquals(List.of(2), drains.removeDrainingTail(topicId));
        // A later request is checked against the policy that the topic has then.
        assertEquals(Errors.INVALID_REQUEST, drains.deletePartitionsError(NAME, 1));
    }

    @Test
    public void testExtensionOfADrainChecksTheCleanupPolicyAgain() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1, 2);
        drains.deletePartitions(NAME, 3);
        drains.setTopicConfig(NAME, TopicConfig.CLEANUP_POLICY_CONFIG, "compact");
        assertEquals(Errors.INVALID_REQUEST, drains.deletePartitionsError(NAME, 2));
        // The repeated request for the target in place is rejected as well: every request is validated in full.
        assertEquals(Errors.INVALID_REQUEST, drains.deletePartitionsError(NAME, 3));
        assertEquals(List.of(3), drains.drainingIds(topicId));
    }

    // ---- the metadata version

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class, names = {"IBP_4_5_IV1", "IBP_4_5_IV0", "IBP_4_4_IV2", "IBP_4_0_IV1"})
    public void testOlderMetadataVersionIsRejected(MetadataVersion version) {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder().setMetadataVersion(version).build();
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1, 2);

        assertEquals(Errors.UNSUPPORTED_VERSION, drains.deletePartitionsError(NAME, 2));
        // The version is checked before anything else about the topic.
        assertEquals(Errors.UNSUPPORTED_VERSION, drains.deletePartitionsError("nonexistent", 2));
        assertEquals(Errors.UNSUPPORTED_VERSION, drains.deletePartitionsError(Topic.GROUP_METADATA_TOPIC_NAME, 2));
        assertEquals(Errors.UNSUPPORTED_VERSION, drains.deletePartitionsError(NAME, 0));
        assertTrue(drains.drainingIds(topicId).isEmpty());
    }

    @Test
    public void testOlderMetadataVersionIsNotChargedAgainstTheQuota() {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder()
            .setMetadataVersion(MetadataVersion.IBP_4_5_IV1).build();
        drains.createTopic(NAME, 4, 0, 1, 2);
        AtomicInteger charged = new AtomicInteger();
        var result = drains.replication.deletePartitions(countingContext(charged), List.of(topic(NAME, 2)));
        assertEquals(Errors.UNSUPPORTED_VERSION.code(), result.response().get(0).errorCode());
        assertEquals(0, charged.get());
    }

    @Test
    public void testSupportedMetadataVersionIsAccepted() {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder()
            .setMetadataVersion(MetadataVersion.IBP_4_5_IV2).build();
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1, 2);
        drains.deletePartitions(NAME, 2);
        assertEquals(List.of(2, 3), drains.drainingIds(topicId));
        assertTrue(MetadataVersion.IBP_4_5_IV2.isDeletePartitionsSupported());
        assertFalse(MetadataVersion.IBP_4_5_IV1.isDeletePartitionsSupported());
    }

    // ---- the mutation quota

    @ParameterizedTest
    @CsvSource({"5, 4, 1", "5, 3, 2", "5, 1, 4", "2, 1, 1"})
    public void testQuotaIsChargedForThePartitionsAddedToTheDrain(int partitions, int count, int expectedCharge) {
        drains.createTopic(NAME, partitions, 0, 1, 2);
        AtomicInteger charged = new AtomicInteger();
        var result = drains.replication.deletePartitions(countingContext(charged), List.of(topic(NAME, count)));
        assertEquals(NONE.code(), result.response().get(0).errorCode());
        assertEquals(expectedCharge, charged.get());
        assertEquals(expectedCharge, result.records().size());
    }

    @Test
    public void testQuotaIsChargedPerTopic() {
        drains.createTopic(NAME, 5, 0, 1, 2);
        drains.createTopic("bar", 4, 0, 1, 2);
        List<Integer> charges = new ArrayList<>();
        var result = drains.replication.deletePartitions(
            anonymousContextFor(ApiKeys.DELETE_PARTITIONS, ApiKeys.DELETE_PARTITIONS.latestVersion(), charges::add),
            List.of(topic(NAME, 2), topic("bar", 3)));
        assertEquals(List.of(3, 1), charges);
        assertEquals(4, result.records().size());
    }

    @Test
    public void testExhaustedQuotaRejectsTheTopicWithoutRecords() {
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1, 2);
        var result = drains.replication.deletePartitions(
            anonymousContextWithMutationQuotaExceededFor(ApiKeys.DELETE_PARTITIONS), List.of(topic(NAME, 2)));
        assertEquals(Errors.THROTTLING_QUOTA_EXCEEDED.code(), result.response().get(0).errorCode());
        assertEquals(QUOTA_EXCEEDED_IN_TEST_MSG, result.response().get(0).errorMessage());
        assertTrue(result.records().isEmpty());
        assertTrue(drains.drainingIds(topicId).isEmpty());
    }

    @Test
    public void testQuotaExhaustedByAnEarlierTopicRejectsOnlyTheLaterOnes() {
        Uuid fooId = drains.createTopic(NAME, 4, 0, 1, 2);
        drains.createTopic("bar", 4, 0, 1, 2);
        AtomicInteger remaining = new AtomicInteger(2);
        ControllerRequestContext context = anonymousContextFor(ApiKeys.DELETE_PARTITIONS,
            ApiKeys.DELETE_PARTITIONS.latestVersion(), partitions -> {
                if (remaining.addAndGet(-partitions) < 0) {
                    throw new ThrottlingQuotaExceededException("quota exceeded");
                }
            });
        var result = drains.replication.deletePartitions(context, List.of(topic(NAME, 2), topic("bar", 3)));
        assertEquals(List.of(NONE, Errors.THROTTLING_QUOTA_EXCEEDED),
            result.response().stream().map(topicResult -> Errors.forCode(topicResult.errorCode())).toList());
        assertEquals(List.of(2, 3), partitionIds(result.records()));
        assertEquals(fooId, ((PartitionDrainingRecord) result.records().get(0).message()).topicId());
    }

    @Test
    public void testRejectedRequestsAreNotCharged() {
        drains.createTopic(NAME, 4, 0, 1, 2);
        drains.createTopic("compacted", 4, Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, "compact"), 0, 1, 2);
        drains.createTopic(Topic.TRANSACTION_STATE_TOPIC_NAME, 4, 0, 1, 2);
        AtomicInteger charged = new AtomicInteger();
        var result = drains.replication.deletePartitions(countingContext(charged), List.of(
            topic(NAME, 0), topic(NAME + "2", 1), topic("compacted", 2), topic(Topic.TRANSACTION_STATE_TOPIC_NAME, 2), topic(NAME, 9)));
        assertTrue(result.response().stream().noneMatch(topicResult -> topicResult.errorCode() == NONE.code()));
        assertEquals(0, charged.get());
        assertTrue(result.records().isEmpty());
    }

    // ---- the record limit of one request

    @Test
    public void testTopicThatAloneExceedsTheRecordLimitIsRejectedAsAWhole() {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder().setMaxRecordsPerBatch(20).build();
        Uuid topicId = drains.createTopic("large", 5, 0, 1, 2);
        // Partitions were added to the topic in several requests, each within the limit.
        drains.createPartitions("large", 15);
        drains.createPartitions("large", 23);

        var result = drains.deletePartitionsResult(topic("large", 1));
        assertEquals(Errors.UNKNOWN_SERVER_ERROR.code(), result.response().get(0).errorCode());
        assertTrue(result.records().isEmpty(), "A topic that is rejected must not be left with a part of its drain records");
        assertTrue(drains.drainingIds(topicId).isEmpty());

        // The same topic can be shrunk in steps that fit.
        assertEquals(20, drains.deletePartitions("large", 3).size());
        assertEquals(2, drains.deletePartitions("large", 1).size());
        assertEquals(22, drains.drainingIds(topicId).size());
    }

    @Test
    public void testTopicAtExactlyTheRecordLimitIsAccepted() {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder().setMaxRecordsPerBatch(20).build();
        drains.createTopic("large", 11, 0, 1, 2);
        drains.createPartitions("large", 21);
        assertEquals(20, drains.deletePartitions("large", 1).size());
    }

    @Test
    public void testTopicThatExceedsTheRemainingCapacityIsRejectedAsAWhole() {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder().setMaxRecordsPerBatch(20).build();
        Uuid smallId = drains.createTopic("small", 4, 0, 1, 2);
        Uuid largeId = drains.createTopic("large", 11, 0, 1, 2);
        drains.createPartitions("large", 20);
        Uuid lastId = drains.createTopic("last", 3, 0, 1, 2);

        // "large" fits alone (19 records) but not after the 3 records of "small". "last" still fits.
        var result = drains.deletePartitionsResult(topic("small", 1), topic("large", 1), topic("last", 1));

        assertEquals(List.of(NONE, Errors.UNKNOWN_SERVER_ERROR, NONE),
            result.response().stream().map(topicResult -> Errors.forCode(topicResult.errorCode())).toList());
        Map<Uuid, Long> recordsPerTopic = result.records().stream()
            .collect(Collectors.groupingBy(record -> ((PartitionDrainingRecord) record.message()).topicId(), Collectors.counting()));
        assertEquals(Map.of(smallId, 3L, lastId, 2L), recordsPerTopic);
        drains.replay(result.records());
        assertTrue(drains.drainingIds(largeId).isEmpty());

        // The rejected topic fits the record limit when it is requested alone.
        assertEquals(19, drains.deletePartitions("large", 1).size());
    }

    @Test
    public void testRejectedOversizedTopicLeavesTheRecordListUntouched() {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder().setMaxRecordsPerBatch(20).build();
        drains.createTopic("large", 11, 0, 1, 2);
        drains.createPartitions("large", 22);
        var result = drains.deletePartitionsResult(topic("large", 1), topic("large", 2));
        // The second entry for the topic fits: 20 records.
        assertEquals(List.of(Errors.UNKNOWN_SERVER_ERROR, NONE),
            result.response().stream().map(topicResult -> Errors.forCode(topicResult.errorCode())).toList());
        assertEquals(IntStream.range(2, 22).boxed().toList(), partitionIds(result.records()));
    }

    @Test
    public void testTopicRejectedByTheRecordLimitIsNotChargedAgainstTheQuota() {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder().setMaxRecordsPerBatch(20).build();
        drains.createTopic("small", 4, 0, 1, 2);
        drains.createTopic("large", 11, 0, 1, 2);
        drains.createPartitions("large", 20);
        drains.createTopic("last", 3, 0, 1, 2);
        List<Integer> charges = new ArrayList<>();

        // "large" does not fit after the 3 records of "small": it adds nothing to the drain, so it costs nothing.
        var result = drains.replication.deletePartitions(
            anonymousContextFor(ApiKeys.DELETE_PARTITIONS, ApiKeys.DELETE_PARTITIONS.latestVersion(), charges::add),
            List.of(topic("small", 1), topic("large", 1), topic("last", 1)));

        assertEquals(List.of(NONE, Errors.UNKNOWN_SERVER_ERROR, NONE),
            result.response().stream().map(topicResult -> Errors.forCode(topicResult.errorCode())).toList());
        assertEquals(List.of(3, 2), charges);
        assertEquals(5, result.records().size());
    }

    @Test
    public void testTopicThatAloneExceedsTheRecordLimitIsNotChargedAgainstTheQuota() {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder().setMaxRecordsPerBatch(20).build();
        drains.createTopic("large", 5, 0, 1, 2);
        drains.createPartitions("large", 15);
        drains.createPartitions("large", 23);
        AtomicInteger charged = new AtomicInteger();

        var result = drains.replication.deletePartitions(countingContext(charged), List.of(topic("large", 1)));

        assertEquals(Errors.UNKNOWN_SERVER_ERROR.code(), result.response().get(0).errorCode());
        assertEquals(0, charged.get());
        assertTrue(result.records().isEmpty());
    }

    // ---- interaction with reassignment

    @Test
    public void testDeletePartitionsAcceptsATailThatIsBeingReassigned() {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder().setBrokers(0, 1, 2, 3).build();
        Uuid topicId = drains.createTopic(NAME, 4, 0, 1, 2);
        ControllerResult<AlterPartitionReassignmentsResponseData> alterResult =
            drains.replication.alterPartitionReassignments(
                new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                    new ReassignableTopic().setName(NAME).setPartitions(List.of(
                        new ReassignablePartition().setPartitionIndex(3).setReplicas(List.of(1, 2, 3)))))));
        drains.replay(alterResult.records());
        assertTrue(drains.partition(topicId, 3).addingReplicas.length > 0);

        drains.deletePartitions(NAME, 2);

        assertEquals(List.of(2, 3), drains.drainingIds(topicId));
        // The reassignment goes on.
        assertArrayEquals(new int[] {3}, drains.partition(topicId, 3).addingReplicas);
    }

    // ---- replaying a removal

    @Test
    public void testRemovePartitionRecordsWhereThePartitionEnded() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1, 2);
        int leaderEpoch = drains.partition(topicId, 2).leaderEpoch;
        drains.replication.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(2).setFinalOffset(1234L));
        assertNull(drains.partition(topicId, 2));
        assertEquals(new RemovedPartition(1234L, leaderEpoch), drains.removed(topicId, 2));
        assertNull(drains.removed(topicId, 1));
        assertNull(drains.removed(Uuid.randomUuid(), 2));
    }

    @Test
    public void testRemovePartitionReplayNeedsTheTopicAndThePartition() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1, 2);
        assertThrows(RuntimeException.class, () -> drains.replication.replay(
            new RemovePartitionRecord().setTopicId(Uuid.randomUuid()).setPartitionId(2).setFinalOffset(0L)));
        assertThrows(RuntimeException.class, () -> drains.replication.replay(
            new RemovePartitionRecord().setTopicId(topicId).setPartitionId(7).setFinalOffset(0L)));
        assertThrows(RuntimeException.class, () -> drains.replication.replay(
            PartitionDrain.cancellation(Uuid.randomUuid(), 2)));
        assertEquals(3, drains.retainedCount(topicId));
    }

    @Test
    public void testTopicRecordRestoresTheRemovedPartitions() {
        Uuid topicId = Uuid.randomUuid();
        TopicRecord record = new TopicRecord().setName(NAME).setTopicId(topicId);
        record.removedPartitions().add(new TopicRecord.RemovedPartition().setPartitionId(2).setFinalOffset(20L).setFinalLeaderEpoch(3));
        record.removedPartitions().add(new TopicRecord.RemovedPartition().setPartitionId(1).setFinalOffset(0L).setFinalLeaderEpoch(0));
        drains.replication.replay(record);
        assertEquals(new RemovedPartition(20L, 3), drains.removed(topicId, 2));
        assertEquals(new RemovedPartition(0L, 0), drains.removed(topicId, 1));
        assertNull(drains.removed(topicId, 0));
    }

    @Test
    public void testRemovePartitionPreservesRetainedPartitionIsr() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1, 2);

        drains.replication.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(2).setFinalOffset(0L));
        drains.replication.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(1).setFinalOffset(0L));

        drains.ctx.fenceBrokers(0);
        PartitionRegistration retainedPartition = drains.partition(topicId, 0);
        assertEquals(1, retainedPartition.leader);
        assertArrayEquals(new int[] {1, 2}, retainedPartition.isr);

        drains.ctx.fenceBrokers(0, 1);
        retainedPartition = drains.partition(topicId, 0);
        assertEquals(2, retainedPartition.leader);
        assertArrayEquals(new int[] {2}, retainedPartition.isr);
        assertNull(drains.partition(topicId, 1));
        assertNull(drains.partition(topicId, 2));
    }

    @Test
    public void testRemovePartitionForgetsItsReplicasInTheIsrIndex() {
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1, 2);
        assertEquals(3, countPartitionsWithBrokerInIsr(1));
        drains.replication.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(2).setFinalOffset(0L));
        assertEquals(2, countPartitionsWithBrokerInIsr(1));
        assertEquals(2, countPartitionsWithBrokerInIsr(0));
    }

    private int countPartitionsWithBrokerInIsr(int brokerId) {
        int count = 0;
        var iterator = drains.replication.brokersToIsrs().iterator(brokerId, false);
        while (iterator.hasNext()) {
            iterator.next();
            count++;
        }
        return count;
    }

    @Test
    public void testRemovePartitionPreservesRetainedPartitionElr() {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder().setElrEnabled(true).build();
        Uuid topicId = drains.createTopic(NAME, 3, 0, 1, 2);
        drains.setTopicConfig(NAME, TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "3");
        drains.ctx.fenceBrokers(2);
        assertArrayEquals(new int[] {2}, drains.partition(topicId, 0).elr);

        drains.replication.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(2).setFinalOffset(0L));
        drains.replication.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(1).setFinalOffset(0L));
        drains.ctx.handleBrokersShutdown(false, 2);

        assertArrayEquals(new int[0], drains.partition(topicId, 0).elr);
        assertFalse(drains.replication.brokersToElrs().partitionsWithBrokerInElr(2).hasNext());
    }

    @Test
    public void testRemovePartitionCleansUpDirectoryAssignments() {
        ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
        Uuid sharedDir = Uuid.fromString("suitdzfTTdqoWcy8VqmkUg");
        Uuid removedDir = Uuid.fromString("yh3acnzGSeurSTj8aIhOjw");
        Uuid followerDir = Uuid.fromString("OmpmJ8RjQliQlEFht56DwQ");
        ctx.registerBrokersWithDirs(0, List.of(sharedDir, removedDir), 1, List.of(followerDir));
        ctx.unfenceBrokers(0, 1);
        Uuid topicId = ctx.createTestTopic(NAME, new int[][] {{0, 1}, {0, 1}, {0, 1}}).topicId();
        ctx.assignReplicasToDirs(0, Map.of(
            new TopicIdPartition(topicId, 0), sharedDir,
            new TopicIdPartition(topicId, 1), sharedDir,
            new TopicIdPartition(topicId, 2), removedDir));

        ctx.replicationControl.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(2).setFinalOffset(0L));
        ctx.replicationControl.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(1).setFinalOffset(0L));

        List<ApiMessageAndVersion> records = new ArrayList<>();
        ctx.replicationControl.handleDirectoriesOffline(0, ctx.currentBrokerEpoch(0), List.of(sharedDir, removedDir), records);
        short recordVersion = ctx.featureControl.metadataVersionOrThrow().partitionChangeRecordVersion();
        assertEquals(List.of(new ApiMessageAndVersion(new PartitionChangeRecord().setTopicId(topicId).
            setPartitionId(0).setLeader(1).setIsr(List.of(1)).setLeaderEpoch(1), recordVersion)),
            records.stream().filter(record -> record.message() instanceof PartitionChangeRecord).collect(Collectors.toList()));
        ctx.replay(records);
        assertEquals(1, ctx.replicationControl.getPartition(topicId, 0).leader);
        assertArrayEquals(new int[] {1}, ctx.replicationControl.getPartition(topicId, 0).isr);
    }

    @Test
    public void testRemoveLeaderlessPartitionBeforeBrokerUnfencing() {
        PartitionDrainTestContext drains = new PartitionDrainTestContext.Builder().setBrokers(0).build();
        Uuid topicId = drains.createTopic(NAME, 2, 0);
        drains.ctx.fenceBrokers(0);
        assertEquals(NO_LEADER, drains.partition(topicId, 0).leader);
        assertEquals(NO_LEADER, drains.partition(topicId, 1).leader);

        drains.replication.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(1).setFinalOffset(0L));
        drains.ctx.unfenceBrokers(0);

        assertEquals(0, drains.partition(topicId, 0).leader);
        assertArrayEquals(new int[] {0}, drains.partition(topicId, 0).isr);
        assertNull(drains.partition(topicId, 1));
        assertNotNull(drains.removed(topicId, 1));
    }

    @Test
    public void testRemovedPartitionIsNoLongerImbalanced() {
        Uuid topicId = drains.createTopic(NAME, 2, 0, 1, 2);
        // The preferred leader fails, which leaves both partitions led by another replica.
        drains.ctx.fenceBrokers(0);
        drains.ctx.unfenceBrokers(0);
        assertTrue(drains.replication.imbalancedPartitions().contains(new TopicIdPartition(topicId, 1)));
        drains.replication.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(1).setFinalOffset(0L));
        assertFalse(drains.replication.imbalancedPartitions().contains(new TopicIdPartition(topicId, 1)));
        assertTrue(drains.replication.imbalancedPartitions().contains(new TopicIdPartition(topicId, 0)));
    }
}
