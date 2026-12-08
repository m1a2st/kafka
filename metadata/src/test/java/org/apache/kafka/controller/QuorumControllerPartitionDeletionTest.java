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
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.StaleBrokerEpochException;
import org.apache.kafka.common.errors.ThrottlingQuotaExceededException;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.common.message.BrokerHeartbeatRequestData;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData;
import org.apache.kafka.common.message.CreatePartitionsRequestData.CreatePartitionsTopic;
import org.apache.kafka.common.message.CreateTopicsRequestData;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopic;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopicConfig;
import org.apache.kafka.common.message.CreateTopicsResponseData.CreatableTopicResult;
import org.apache.kafka.common.message.DeletePartitionsRequestData.DeletePartitionsTopic;
import org.apache.kafka.common.message.DeletePartitionsResponseData.DeletePartitionsTopicResult;
import org.apache.kafka.common.message.UpdateFeaturesRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.metadata.PartitionDrain;
import org.apache.kafka.metadata.PartitionDrain.State;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.RemovedPartition;
import org.apache.kafka.metadata.bootstrap.BootstrapMetadata;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.kafka.controller.ControllerRequestContextUtil.ANONYMOUS_CONTEXT;
import static org.apache.kafka.controller.ControllerRequestContextUtil.anonymousContextFor;
import static org.apache.kafka.controller.QuorumControllerIntegrationTestUtils.forceRenounce;
import static org.apache.kafka.controller.QuorumControllerIntegrationTestUtils.registerBrokersAndUnfence;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Partition deletion through a quorum of controllers: real metadata log offsets, the periodic check of the
 * draining partitions, validate-only requests and controller failover. The clock only moves when a test moves it.
 */
@Timeout(120)
class QuorumControllerPartitionDeletionTest {
    private static final long CHECK_INTERVAL_MS = 1_000L;
    private static final long HOUR_MS = TimeUnit.HOURS.toMillis(1);

    private final MockTime time = new MockTime(0, 1_000_000_000L, 0L);
    private Map<Integer, Long> brokerEpochs;
    private int markers = 0;

    private QuorumControllerTestEnv newEnv(MockRaftClientTestEnv clientEnv) throws Exception {
        return newEnv(clientEnv, OptionalLong.of(CHECK_INTERVAL_MS), MetadataVersion.latestTesting());
    }

    private QuorumControllerTestEnv newEnv(
        MockRaftClientTestEnv clientEnv,
        OptionalLong checkIntervalMs,
        MetadataVersion metadataVersion
    ) throws Exception {
        // Broker sessions never expire on their own, however far a test moves the clock.
        return new QuorumControllerTestEnv.Builder(clientEnv)
            .setSessionTimeoutMillis(OptionalLong.of(TimeUnit.DAYS.toMillis(10_000)))
            .setBootstrapMetadata(BootstrapMetadata.fromVersion(metadataVersion, "test-provided version"))
            .setControllerBuilderInitializer(builder -> {
                builder.setTime(time).setConfigSchema(PartitionDrainTestContext.configSchema());
                checkIntervalMs.ifPresent(builder::setPartitionDrainCheckIntervalMs);
            })
            .build();
    }

    private static Uuid createTopic(
        QuorumController active,
        String name,
        int numPartitions,
        long graceMs,
        long timeoutMs
    ) throws Exception {
        return createTopic(active, name, numPartitions, Map.of(
            TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, Long.toString(graceMs),
            TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, Long.toString(timeoutMs)));
    }

    private static Uuid createTopic(
        QuorumController active,
        String name,
        int numPartitions,
        Map<String, String> configs
    ) throws Exception {
        CreatableTopic topic = new CreatableTopic().setName(name).setNumPartitions(numPartitions)
            .setReplicationFactor((short) 2);
        configs.forEach((key, value) -> topic.configs().add(new CreatableTopicConfig().setName(key).setValue(value)));
        CreateTopicsRequestData request = new CreateTopicsRequestData();
        request.topics().add(topic);
        CreatableTopicResult result = active.createTopics(ANONYMOUS_CONTEXT, request, Set.of(name), false)
            .get().topics().find(name);
        assertEquals(Errors.NONE, Errors.forCode(result.errorCode()), result.errorMessage());
        return result.topicId();
    }

    /**
     * A topic whose drains are fenced when they are accepted and whose deadline is the time of acceptance.
     */
    private static Uuid createImmediateTopic(QuorumController active, String name, int numPartitions) throws Exception {
        return createTopic(active, name, numPartitions, 0, 0);
    }

    private static Errors deletePartitions(QuorumController active, String name, int count, boolean validateOnly) throws Exception {
        List<DeletePartitionsTopicResult> results = active.deletePartitions(anonymousContextFor(ApiKeys.DELETE_PARTITIONS),
            List.of(new DeletePartitionsTopic().setName(name).setCount(count)), validateOnly).get();
        assertEquals(1, results.size());
        assertEquals(name, results.get(0).name());
        return Errors.forCode(results.get(0).errorCode());
    }

    private static void deletePartitions(QuorumController active, String name, int count) throws Exception {
        assertEquals(Errors.NONE, deletePartitions(active, name, count, false));
    }

    private static Errors createPartitions(
        QuorumController active,
        String name,
        int count,
        boolean reopenOnly,
        boolean validateOnly
    ) throws Exception {
        var results = active.createPartitions(anonymousContextFor(ApiKeys.CREATE_PARTITIONS),
            List.of(new CreatePartitionsTopic().setName(name).setCount(count).setAssignments(reopenOnly ? List.of() : null)),
            validateOnly).get();
        return Errors.forCode(results.get(0).errorCode());
    }

    private static PartitionRegistration partition(QuorumController controller, Uuid topicId, int partitionId) throws Exception {
        return controller.appendReadEvent("getPartition", OptionalLong.empty(),
            () -> controller.replicationControl().getPartition(topicId, partitionId)).get();
    }

    private static PartitionDrain drain(QuorumController controller, Uuid topicId, int partitionId) throws Exception {
        return controller.appendReadEvent("getPartitionDrain", OptionalLong.empty(),
            () -> controller.replicationControl().getPartitionDrain(topicId, partitionId)).get();
    }

    private static RemovedPartition removed(QuorumController controller, Uuid topicId, int partitionId) throws Exception {
        return controller.appendReadEvent("getRemovedPartition", OptionalLong.empty(),
            () -> controller.replicationControl().getRemovedPartition(topicId, partitionId)).get();
    }

    private static State state(QuorumController controller, Uuid topicId, int partitionId) throws Exception {
        PartitionDrain drain = drain(controller, topicId, partitionId);
        PartitionRegistration partition = partition(controller, topicId, partitionId);
        return drain == null || partition == null ? State.NOT_DRAINING : drain.state(partition.partitionEpoch);
    }

    private Errors report(
        QuorumController active,
        int brokerId,
        Uuid topicId,
        int partitionId,
        PartitionRegistration evaluated,
        long metadataOffset,
        long logEndOffset
    ) throws Exception {
        ConfirmPartitionDrainRequestData request = new ConfirmPartitionDrainRequestData()
            .setBrokerId(brokerId).setBrokerEpoch(brokerEpochs.get(brokerId));
        request.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(topicId).setPartitions(List.of(
            new ConfirmPartitionDrainRequestData.PartitionData().setPartitionIndex(partitionId)
                .setLeaderEpoch(evaluated.leaderEpoch).setPartitionEpoch(evaluated.partitionEpoch)
                .setMetadataOffset(metadataOffset).setLogEndOffset(logEndOffset))));
        var response = active.confirmPartitionDrain(anonymousContextFor(ApiKeys.CONFIRM_PARTITION_DRAIN), request).get();
        assertEquals(Errors.NONE.code(), response.errorCode());
        return Errors.forCode(response.topics().get(0).partitions().get(0).errorCode());
    }

    /**
     * Confirm the partition as its current leader would after applying all the metadata written so far.
     */
    private Errors confirm(QuorumController active, Uuid topicId, int partitionId) throws Exception {
        PartitionRegistration current = partition(active, topicId, partitionId);
        return report(active, current.leader, topicId, partitionId, current, Long.MAX_VALUE, -1L);
    }

    private Errors reportFinalOffset(QuorumController active, Uuid topicId, int partitionId, long offset) throws Exception {
        PartitionRegistration current = partition(active, topicId, partitionId);
        return report(active, current.leader, topicId, partitionId, current, Long.MAX_VALUE, offset);
    }

    /**
     * The offset of the last record in the log. The mock Raft client reports it as its high watermark.
     */
    private static long lastOffset(MockRaftClientTestEnv clientEnv) {
        return clientEnv.activeRaftClient().get().highWatermark().getAsLong();
    }

    /**
     * An offset that covers every record written so far, including those of the periodic check, which are
     * committed asynchronously: a write that is made and committed now comes after all of them.
     */
    private long committedOffset(QuorumController active, MockRaftClientTestEnv clientEnv) throws Exception {
        createTopic(active, "offset-probe-" + markers++, 1, Map.of());
        return lastOffset(clientEnv);
    }

    /**
     * Let the periodic check of the draining partitions run at least once on the active controller. A marker
     * partition that is at the end of a one millisecond grace period shows that the check has run: the check
     * fences it. This makes it possible to assert that the check left some other partition alone.
     */
    private void runCheck(QuorumController active) throws Exception {
        String marker = "marker-" + markers++;
        Uuid markerId = createTopic(active, marker, 2, 1, 1000 * HOUR_MS);
        deletePartitions(active, marker, 1);
        TestUtils.waitForCondition(() -> {
            time.sleep(CHECK_INTERVAL_MS + 1);
            return drain(active, markerId, 1).writesFenced();
        }, "The periodic check did not fence the drain of " + marker);
    }

    // ---- the lifecycle

    @Test
    void testDrainedPartitionsAreSealedByThePeriodicCheckRemovedOnTheReportAndRecreated() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(3).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid topicId = createImmediateTopic(active, "foo", 3);
            PartitionRegistration retained = partition(active, topicId, 0);
            int removedLeaderEpoch = partition(active, topicId, 2).leaderEpoch;

            deletePartitions(active, "foo", 1);
            assertEquals(State.WRITES_FENCED, state(active, topicId, 2));
            runCheck(active);
            assertEquals(State.WRITES_FENCED, state(active, topicId, 2), "A drain was sealed without its leader's confirmation");

            // The highest ID goes first, and partition 1 stays until its own leader confirms.
            assertEquals(Errors.NONE, confirm(active, topicId, 2));
            assertEquals(State.CONFIRMED, state(active, topicId, 2));
            runCheck(active);
            assertEquals(State.SEALED, state(active, topicId, 2));
            assertEquals(State.WRITES_FENCED, state(active, topicId, 1));

            assertEquals(Errors.NONE, reportFinalOffset(active, topicId, 2, 2222L));
            assertNull(partition(active, topicId, 2));
            assertEquals(new RemovedPartition(2222L, removedLeaderEpoch), removed(active, topicId, 2));
            assertNotNull(partition(active, topicId, 1));
            assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, report(active, 0, topicId, 2, retained, Long.MAX_VALUE, -1L));

            assertEquals(Errors.NONE, confirm(active, topicId, 1));
            runCheck(active);
            assertEquals(State.SEALED, state(active, topicId, 1));
            assertEquals(Errors.NONE, reportFinalOffset(active, topicId, 1, 1111L));
            assertNull(partition(active, topicId, 1));
            assertEquals(retained, partition(active, topicId, 0));

            assertEquals(Errors.NONE, createPartitions(active, "foo", 3, false, false));
            for (int partitionId = 1; partitionId < 3; partitionId++) {
                PartitionRegistration recreated = partition(active, topicId, partitionId);
                assertEquals(removedLeaderEpoch + 1, recreated.startLeaderEpoch);
                assertEquals(recreated.startLeaderEpoch, recreated.leaderEpoch);
                assertEquals(partitionId == 1 ? 1111L : 2222L, recreated.startOffset);
                assertNull(removed(active, topicId, partitionId));
            }
            // The standby controllers reach the same state from the log.
            for (QuorumController controller : controlEnv.controllers()) {
                TestUtils.waitForCondition(
                    () -> partition(active, topicId, 2).equals(partition(controller, topicId, 2)),
                    "Controller " + controller.nodeId() + " did not replay the recreated partition");
                assertNull(drain(controller, topicId, 2));
                assertNull(removed(controller, topicId, 2));
            }
        }
    }

    @Test
    void testStandbyControllersReplayEveryStepOfADrain() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(3).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid topicId = createTopic(active, "foo", 3, HOUR_MS, HOUR_MS);
            long accepted = time.milliseconds();
            deletePartitions(active, "foo", 1);

            for (State expected : new State[] {State.WRITE_GRACE, State.WRITES_FENCED, State.CONFIRMED, State.SEALED}) {
                switch (expected) {
                    case WRITES_FENCED -> {
                        time.sleep(HOUR_MS);
                        runCheck(active);
                    }
                    case CONFIRMED -> {
                        assertEquals(Errors.NONE, confirm(active, topicId, 2));
                        assertEquals(Errors.NONE, confirm(active, topicId, 1));
                    }
                    case SEALED -> {
                        time.sleep(HOUR_MS);
                        runCheck(active);
                    }
                    default -> { }
                }
                assertEquals(expected, state(active, topicId, 2));
                PartitionDrain activeDrain = drain(active, topicId, 2);
                for (QuorumController controller : controlEnv.controllers()) {
                    TestUtils.waitForCondition(() -> activeDrain.equals(drain(controller, topicId, 2)),
                        "Controller " + controller.nodeId() + " did not replay the drain at step " + expected);
                }
            }
            assertTrue(drain(active, topicId, 2).writeFenceMs() >= accepted + HOUR_MS);

            assertEquals(Errors.NONE, reportFinalOffset(active, topicId, 2, 20L));
            assertEquals(Errors.NONE, reportFinalOffset(active, topicId, 1, 10L));
            for (QuorumController controller : controlEnv.controllers()) {
                TestUtils.waitForCondition(() -> partition(controller, topicId, 1) == null,
                    "Controller " + controller.nodeId() + " did not replay the removal");
                assertEquals(new RemovedPartition(20L, 0), removed(controller, topicId, 2));
                assertEquals(new RemovedPartition(10L, 0), removed(controller, topicId, 1));
                assertNull(drain(controller, topicId, 1));
            }
        }
    }

    // ---- the periodic check

    /**
     * Start a drain with a one hour grace period, move the clock to the planned fence time, and then on in
     * small steps until the periodic check has recorded the fence.
     *
     * @return how long after the planned time the fence was recorded.
     */
    private long delayOfTheWriteFence(QuorumController active, long stepMs) throws Exception {
        Uuid topicId = createTopic(active, "foo", 2, HOUR_MS, HOUR_MS);
        deletePartitions(active, "foo", 1);
        long planned = drain(active, topicId, 1).writeFenceMs();
        assertEquals(time.milliseconds() + HOUR_MS, planned);

        // Nothing is fenced while the grace period lasts, however often the check runs.
        time.sleep(HOUR_MS - 10 * stepMs);
        for (int i = 0; i < 9; i++) {
            time.sleep(stepMs);
            assertFalse(drain(active, topicId, 1).writesFenced());
        }
        time.sleep(planned - time.milliseconds());
        TestUtils.waitForCondition(() -> {
            if (drain(active, topicId, 1).writesFenced()) {
                return true;
            }
            time.sleep(stepMs);
            return false;
        }, "The periodic check did not fence the partition");

        PartitionDrain fenced = drain(active, topicId, 1);
        // The fence time is the time at which the fence was recorded, and the full drain interval follows it.
        assertEquals(HOUR_MS, fenced.deadlineMs() - fenced.writeFenceMs());
        return fenced.writeFenceMs() - planned;
    }

    @Test
    void testWriteFenceIsRecordedWithinOneConfiguredCheckInterval() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv, OptionalLong.of(5_000L), MetadataVersion.latestTesting())
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            long delayMs = delayOfTheWriteFence(active, 250L);
            assertTrue(delayMs >= 0 && delayMs <= 5_000L + 250L, "The fence was recorded " + delayMs + " ms late");
        }
    }

    @Test
    void testWriteFenceIsRecordedWithinOneDefaultCheckInterval() throws Throwable {
        assertEquals(30_000L, QuorumController.DEFAULT_PARTITION_DRAIN_CHECK_INTERVAL_MS);
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv, OptionalLong.empty(), MetadataVersion.latestTesting())
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            long delayMs = delayOfTheWriteFence(active, 1_000L);
            assertTrue(delayMs >= 0 && delayMs <= 30_000L + 1_000L, "The fence was recorded " + delayMs + " ms late");
        }
    }

    /**
     * Start a drain that is fenced at once and has a one hour drain interval, confirm it, move the clock to the
     * deadline, and then on in small steps until the periodic check has sealed the partition.
     *
     * @return how long after the deadline the seal was seen.
     */
    private long delayOfTheSeal(QuorumController active, long stepMs) throws Exception {
        Uuid topicId = createTopic(active, "foo", 2, 0, HOUR_MS);
        deletePartitions(active, "foo", 1);
        long deadline = drain(active, topicId, 1).deadlineMs();
        assertEquals(time.milliseconds() + HOUR_MS, deadline);
        assertEquals(Errors.NONE, confirm(active, topicId, 1));

        // Nothing is sealed before the deadline, however often the check runs.
        time.sleep(HOUR_MS - 10 * stepMs);
        for (int i = 0; i < 9; i++) {
            time.sleep(stepMs);
            assertEquals(State.CONFIRMED, state(active, topicId, 1));
        }
        time.sleep(deadline - time.milliseconds());
        TestUtils.waitForCondition(() -> {
            if (drain(active, topicId, 1).sealed()) {
                return true;
            }
            time.sleep(stepMs);
            return false;
        }, "The periodic check did not seal the partition");
        // The seal changes nothing else of the drain.
        assertEquals(deadline, drain(active, topicId, 1).deadlineMs());
        return time.milliseconds() - deadline;
    }

    @Test
    void testSealIsRecordedWithinOneConfiguredCheckIntervalAfterTheDeadline() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv, OptionalLong.of(5_000L), MetadataVersion.latestTesting())
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            long delayMs = delayOfTheSeal(active, 250L);
            assertTrue(delayMs <= 5_000L + 250L, "The seal was recorded " + delayMs + " ms after the deadline");
        }
    }

    @Test
    void testSealIsRecordedWithinOneDefaultCheckIntervalAfterTheDeadline() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv, OptionalLong.empty(), MetadataVersion.latestTesting())
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            long delayMs = delayOfTheSeal(active, 1_000L);
            assertTrue(delayMs <= 30_000L + 1_000L, "The seal was recorded " + delayMs + " ms after the deadline");
        }
    }

    @Test
    void testZeroTimeoutIsSealedByTheCheckThatFollowsTheConfirmation() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid topicId = createImmediateTopic(active, "foo", 2);
            deletePartitions(active, "foo", 1);
            runCheck(active);
            runCheck(active);
            assertEquals(State.WRITES_FENCED, state(active, topicId, 1));
            assertEquals(Errors.NONE, confirm(active, topicId, 1));
            // The confirmation does not seal: the seal is the periodic check's.
            assertEquals(State.CONFIRMED, state(active, topicId, 1));
            assertEquals(Errors.INVALID_REQUEST, reportFinalOffset(active, topicId, 1, 5L));
            runCheck(active);
            assertEquals(State.SEALED, state(active, topicId, 1));
            assertEquals(Errors.NONE, reportFinalOffset(active, topicId, 1, 5L));
            assertNull(partition(active, topicId, 1));
        }
    }

    // ---- metadata offsets in the log

    @Test
    void testConfirmationMustCoverTheFenceRecordInTheLog() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid topicId = createTopic(active, "foo", 2, HOUR_MS, 0);
            deletePartitions(active, "foo", 1);
            long offsetAfterDrain = lastOffset(clientEnv);
            PartitionRegistration current = partition(active, topicId, 1);
            // Not fenced yet: nothing can be confirmed, with whatever metadata.
            assertEquals(Errors.INVALID_REQUEST, report(active, current.leader, topicId, 1, current, Long.MAX_VALUE, -1L));

            time.sleep(HOUR_MS);
            runCheck(active);
            assertTrue(drain(active, topicId, 1).writesFenced());
            long offsetAfterFence = committedOffset(active, clientEnv);
            assertTrue(offsetAfterFence > offsetAfterDrain);

            // The leader evaluated the partition with metadata from before the fence was recorded.
            assertEquals(Errors.INVALID_UPDATE_VERSION,
                report(active, current.leader, topicId, 1, current, offsetAfterDrain, -1L));
            runCheck(active);
            assertEquals(State.WRITES_FENCED, state(active, topicId, 1));

            assertEquals(Errors.NONE, report(active, current.leader, topicId, 1, current, offsetAfterFence, -1L));
            runCheck(active);
            assertEquals(State.SEALED, state(active, topicId, 1));
        }
    }

    @Test
    void testFinalOffsetMustCoverTheSealRecordInTheLog() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid topicId = createImmediateTopic(active, "foo", 2);
            deletePartitions(active, "foo", 1);
            assertEquals(Errors.NONE, confirm(active, topicId, 1));
            long offsetAfterConfirmation = lastOffset(clientEnv);
            runCheck(active);
            assertEquals(State.SEALED, state(active, topicId, 1));
            long offsetAfterSeal = committedOffset(active, clientEnv);
            PartitionRegistration current = partition(active, topicId, 1);

            assertEquals(Errors.INVALID_UPDATE_VERSION,
                report(active, current.leader, topicId, 1, current, offsetAfterConfirmation, 50L));
            assertNotNull(partition(active, topicId, 1));
            assertEquals(Errors.NONE, report(active, current.leader, topicId, 1, current, offsetAfterSeal, 50L));
            assertNull(partition(active, topicId, 1));
            assertEquals(50L, removed(active, topicId, 1).finalOffset());
        }
    }

    // ---- controller failover

    @Test
    void testConfirmationSurvivesControllerFailover() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(3).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController first = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(first, 2);
            Uuid topicId = createImmediateTopic(first, "foo", 3);
            Uuid otherId = createImmediateTopic(first, "bar", 2);
            deletePartitions(first, "foo", 1);
            deletePartitions(first, "bar", 1);
            assertEquals(Errors.NONE, confirm(first, topicId, 2));
            assertEquals(Errors.NONE, confirm(first, topicId, 1));

            forceRenounce(first);
            QuorumController second = controlEnv.activeController(true);
            assertEquals(State.CONFIRMED, state(second, topicId, 2));

            // The new active controller seals the confirmed partitions without hearing from their leader again,
            // and still waits for the partition that nobody confirmed.
            runCheck(second);
            assertEquals(State.SEALED, state(second, topicId, 2));
            assertEquals(State.SEALED, state(second, topicId, 1));
            assertEquals(State.WRITES_FENCED, state(second, otherId, 1));

            assertEquals(Errors.NONE, reportFinalOffset(second, topicId, 2, 20L));
            assertEquals(Errors.NONE, reportFinalOffset(second, topicId, 1, 10L));
            assertNull(partition(second, topicId, 1));
            assertEquals(Errors.NONE, confirm(second, otherId, 1));
            runCheck(second);
            assertEquals(State.SEALED, state(second, otherId, 1));
        }
    }

    @Test
    void testSealAndFinalOffsetSurviveControllerFailover() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(3).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController first = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(first, 2);
            Uuid topicId = createImmediateTopic(first, "foo", 3);
            deletePartitions(first, "foo", 1);
            assertEquals(Errors.NONE, confirm(first, topicId, 2));
            assertEquals(Errors.NONE, confirm(first, topicId, 1));
            runCheck(first);
            assertEquals(State.SEALED, state(first, topicId, 2));
            // The lower partition reports first, so its offset is recorded and it waits for the higher one.
            assertEquals(Errors.NONE, reportFinalOffset(first, topicId, 1, 10L));
            assertEquals(State.READY_FOR_REMOVAL, state(first, topicId, 1));
            long offsetBeforeFailover = lastOffset(clientEnv);

            forceRenounce(first);
            QuorumController second = controlEnv.activeController(true);
            assertEquals(State.SEALED, state(second, topicId, 2));
            assertEquals(State.READY_FOR_REMOVAL, state(second, topicId, 1));
            assertEquals(10L, drain(second, topicId, 1).finalOffset());
            runCheck(second);
            assertNotNull(partition(second, topicId, 1));

            // A report that the leader evaluated before the failover is still good: it covers the seal record.
            PartitionRegistration current = partition(second, topicId, 2);
            assertEquals(Errors.NONE, report(second, current.leader, topicId, 2, current, offsetBeforeFailover, 20L));
            assertNull(partition(second, topicId, 2));
            assertNull(partition(second, topicId, 1));
            assertEquals(new RemovedPartition(10L, 0), removed(second, topicId, 1));
            assertEquals(new RemovedPartition(20L, 0), removed(second, topicId, 2));
        }
    }

    @Test
    void testFailoverAcrossTheWriteFenceTime() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(3).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController first = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(first, 2);
            Uuid topicId = createTopic(first, "foo", 2, HOUR_MS, 3 * HOUR_MS);
            deletePartitions(first, "foo", 1);
            PartitionDrain planned = drain(first, topicId, 1);

            // No controller is active while the grace period ends.
            forceRenounce(first);
            time.sleep(HOUR_MS + 10 * 60_000);
            QuorumController second = controlEnv.activeController(true);
            runCheck(second);

            // The next active controller fences on its first check and moves the deadline later by the delay.
            PartitionDrain fenced = drain(second, topicId, 1);
            assertTrue(fenced.writesFenced());
            assertTrue(fenced.writeFenceMs() >= planned.writeFenceMs() + 10 * 60_000);
            assertEquals(3 * HOUR_MS, fenced.deadlineMs() - fenced.writeFenceMs());
        }
    }

    @Test
    void testFailoverDuringTheDrainIntervalKeepsTheRecordedTimes() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(3).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController first = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(first, 2);
            Uuid topicId = createTopic(first, "foo", 2, 0, 3 * HOUR_MS);
            deletePartitions(first, "foo", 1);
            PartitionDrain recorded = drain(first, topicId, 1);
            assertTrue(recorded.writesFenced());

            forceRenounce(first);
            time.sleep(HOUR_MS);
            QuorumController second = controlEnv.activeController(true);
            runCheck(second);
            assertEquals(recorded, drain(second, topicId, 1));
            // An unconfirmed drain keeps waiting for its leader, also after the deadline.
            time.sleep(3 * HOUR_MS);
            runCheck(second);
            assertEquals(recorded, drain(second, topicId, 1));
            assertEquals(Errors.NONE, confirm(second, topicId, 1));
            runCheck(second);
            assertEquals(State.SEALED, state(second, topicId, 1));
        }
    }

    // ---- brokers

    @Test
    void testLeaderFailureVoidsItsConfirmation() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 3);
            Uuid topicId = createImmediateTopic(active, "foo", 2);
            deletePartitions(active, "foo", 1);
            PartitionRegistration confirmed = partition(active, topicId, 1);
            int oldLeader = confirmed.leader;
            assertEquals(Errors.NONE, confirm(active, topicId, 1));

            // The leader asks to be fenced, and the other replica takes over before the periodic check runs.
            active.processBrokerHeartbeat(ANONYMOUS_CONTEXT, new BrokerHeartbeatRequestData().setBrokerId(oldLeader)
                .setBrokerEpoch(brokerEpochs.get(oldLeader)).setCurrentMetadataOffset(100000L).setWantFence(true)).get();
            PartitionRegistration afterFailover = partition(active, topicId, 1);
            assertNotEquals(oldLeader, afterFailover.leader);
            assertEquals(State.WRITES_FENCED, state(active, topicId, 1));
            runCheck(active);
            assertEquals(State.WRITES_FENCED, state(active, topicId, 1), "The partition was sealed on the word of a leader that is gone");

            assertEquals(Errors.FENCED_LEADER_EPOCH, report(active, oldLeader, topicId, 1, confirmed, Long.MAX_VALUE, -1L));
            assertEquals(Errors.INVALID_REQUEST, report(active, oldLeader, topicId, 1, afterFailover, Long.MAX_VALUE, -1L));

            assertEquals(Errors.NONE, confirm(active, topicId, 1));
            runCheck(active);
            assertEquals(State.SEALED, state(active, topicId, 1));
        }
    }

    @Test
    void testReportWithAStaleBrokerEpochFailsTheRequest() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid topicId = createImmediateTopic(active, "foo", 2);
            deletePartitions(active, "foo", 1);
            PartitionRegistration current = partition(active, topicId, 1);
            long currentEpoch = brokerEpochs.get(current.leader);
            brokerEpochs.put(current.leader, currentEpoch - 1);

            ExecutionException e = assertThrows(ExecutionException.class, () -> confirm(active, topicId, 1));
            assertInstanceOf(StaleBrokerEpochException.class, e.getCause());
            runCheck(active);
            assertEquals(State.WRITES_FENCED, state(active, topicId, 1));

            brokerEpochs.put(current.leader, currentEpoch);
            assertEquals(Errors.NONE, confirm(active, topicId, 1));
        }
    }

    // ---- other requests

    @Test
    void testTopicDeletionDuringDrainLeavesNothingForThePeriodicCheck() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid topicId = createImmediateTopic(active, "foo", 3);
            deletePartitions(active, "foo", 1);
            assertEquals(Errors.NONE, confirm(active, topicId, 2));
            PartitionRegistration deleted = partition(active, topicId, 2);

            assertEquals(Errors.NONE, active.deleteTopics(anonymousContextFor(ApiKeys.DELETE_TOPICS), Set.of(topicId))
                .get().get(topicId).error());
            // The check keeps working for other topics after the drains of a deleted topic are gone.
            runCheck(active);
            runCheck(active);
            assertNull(partition(active, topicId, 2));
            assertNull(drain(active, topicId, 2));
            assertEquals(Errors.UNKNOWN_TOPIC_ID, report(active, deleted.leader, topicId, 2, deleted, Long.MAX_VALUE, -1L));
            assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, deletePartitions(active, "foo", 1, false));
        }
    }

    @Test
    void testValidateOnlyPerformsEveryCheckAndWritesNothing() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid topicId = createTopic(active, "foo", 4, HOUR_MS, HOUR_MS);
            createTopic(active, "compacted", 4, Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, "compact"));
            createTopic(active, Topic.GROUP_METADATA_TOPIC_NAME, 4, Map.of());
            long offsetBefore = lastOffset(clientEnv);

            // A request that would be accepted.
            assertEquals(Errors.NONE, deletePartitions(active, "foo", 2, true));
            // Every kind of rejection.
            assertEquals(Errors.INVALID_PARTITIONS, deletePartitions(active, "foo", 0, true));
            assertEquals(Errors.INVALID_PARTITIONS, deletePartitions(active, "foo", 4, true));
            assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, deletePartitions(active, "missing", 1, true));
            assertEquals(Errors.INVALID_TOPIC_EXCEPTION, deletePartitions(active, Topic.GROUP_METADATA_TOPIC_NAME, 2, true));
            assertEquals(Errors.INVALID_REQUEST, deletePartitions(active, "compacted", 2, true));
            var allowed = active.deletePartitions(anonymousContextFor(ApiKeys.DELETE_PARTITIONS),
                List.of(new DeletePartitionsTopic().setName("compacted").setCount(2).setAllowCompacted(true)), true).get();
            assertEquals(Errors.NONE.code(), allowed.get(0).errorCode());

            // Nothing was written: no drain is recorded and the target is not reserved.
            assertEquals(offsetBefore, lastOffset(clientEnv));
            for (int partitionId = 0; partitionId < 4; partitionId++) {
                assertNull(drain(active, topicId, partitionId));
            }
            assertEquals(Errors.NONE, deletePartitions(active, "foo", 3, true));

            // The real request starts the drain. Validation then sees the drain in progress.
            deletePartitions(active, "foo", 2);
            long offsetAfterDrain = lastOffset(clientEnv);
            assertEquals(Errors.NONE, deletePartitions(active, "foo", 2, true));
            assertEquals(Errors.INVALID_PARTITIONS, deletePartitions(active, "foo", 3, true));
            assertEquals(Errors.NONE, deletePartitions(active, "foo", 1, true));
            assertEquals(offsetAfterDrain, lastOffset(clientEnv));
            assertNull(drain(active, topicId, 1));
            assertEquals(State.WRITE_GRACE, state(active, topicId, 2));
        }
    }

    @Test
    void testValidateOnlyEvaluatesTheMutationQuota() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid topicId = createTopic(active, "foo", 5, HOUR_MS, HOUR_MS);
            AtomicInteger charged = new AtomicInteger();
            ControllerRequestContext counting = anonymousContextFor(ApiKeys.DELETE_PARTITIONS,
                ApiKeys.DELETE_PARTITIONS.latestVersion(), charged::addAndGet);

            var validated = active.deletePartitions(counting,
                List.of(new DeletePartitionsTopic().setName("foo").setCount(2)), true).get();
            assertEquals(Errors.NONE.code(), validated.get(0).errorCode());
            assertEquals(3, charged.get());

            ControllerRequestContext exhausted = anonymousContextFor(ApiKeys.DELETE_PARTITIONS,
                ApiKeys.DELETE_PARTITIONS.latestVersion(), partitions -> {
                    throw new ThrottlingQuotaExceededException("quota exceeded");
                });
            for (boolean validateOnly : new boolean[] {true, false}) {
                var throttled = active.deletePartitions(exhausted,
                    List.of(new DeletePartitionsTopic().setName("foo").setCount(2)), validateOnly).get();
                assertEquals(Errors.THROTTLING_QUOTA_EXCEEDED.code(), throttled.get(0).errorCode());
            }
            assertNull(drain(active, topicId, 4));

            // The repeated request for a drain in progress is not charged, validate-only or not.
            deletePartitions(active, "foo", 2);
            for (boolean validateOnly : new boolean[] {true, false}) {
                var repeated = active.deletePartitions(exhausted,
                    List.of(new DeletePartitionsTopic().setName("foo").setCount(2)), validateOnly).get();
                assertEquals(Errors.NONE.code(), repeated.get(0).errorCode());
            }
        }
    }

    @Test
    void testRepeatedRequestWritesNoRecord() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid topicId = createTopic(active, "foo", 4, HOUR_MS, HOUR_MS);
            deletePartitions(active, "foo", 2);
            PartitionDrain accepted = drain(active, topicId, 3);
            long offsetAfterDrain = lastOffset(clientEnv);

            time.sleep(60_000);
            deletePartitions(active, "foo", 2);
            assertEquals(offsetAfterDrain, lastOffset(clientEnv));
            assertEquals(accepted, drain(active, topicId, 3));
        }
    }

    @Test
    void testEmptyRequestCompletesAtOnce() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            var future = active.deletePartitions(anonymousContextFor(ApiKeys.DELETE_PARTITIONS), List.of(), false);
            assertTrue(future.isDone());
            assertTrue(future.get().isEmpty());
        }
    }

    @Test
    void testTopicsOfOneRequestAreAcceptedIndependently() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid fooId = createTopic(active, "foo", 3, HOUR_MS, HOUR_MS);
            Uuid barId = createTopic(active, "bar", 3, HOUR_MS, HOUR_MS);
            var results = active.deletePartitions(anonymousContextFor(ApiKeys.DELETE_PARTITIONS), List.of(
                new DeletePartitionsTopic().setName("foo").setCount(2),
                new DeletePartitionsTopic().setName("missing").setCount(1),
                new DeletePartitionsTopic().setName("bar").setCount(7)), false).get();
            assertEquals(List.of(Errors.NONE.code(), Errors.UNKNOWN_TOPIC_OR_PARTITION.code(), Errors.INVALID_PARTITIONS.code()),
                results.stream().map(DeletePartitionsTopicResult::errorCode).toList());
            assertEquals(State.WRITE_GRACE, state(active, fooId, 2));
            assertEquals(State.NOT_DRAINING, state(active, barId, 2));
        }
    }

    @Test
    void testReopenThroughCreatePartitions() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid topicId = createImmediateTopic(active, "foo", 4);
            deletePartitions(active, "foo", 1);
            for (int partitionId = 1; partitionId < 4; partitionId++) {
                assertEquals(Errors.NONE, confirm(active, topicId, partitionId));
            }
            runCheck(active);
            assertEquals(State.SEALED, state(active, topicId, 3));
            PartitionRegistration sealedPartition = partition(active, topicId, 2);

            // A validate-only request reopens nothing.
            assertEquals(Errors.NONE, createPartitions(active, "foo", 4, true, true));
            assertEquals(State.SEALED, state(active, topicId, 3));

            // The highest ID is removed, after which a reopen-only request up to four cannot succeed.
            assertEquals(Errors.NONE, reportFinalOffset(active, topicId, 3, 30L));
            assertEquals(Errors.INVALID_REPLICA_ASSIGNMENT, createPartitions(active, "foo", 4, true, false));
            assertEquals(State.SEALED, state(active, topicId, 2));

            assertEquals(Errors.NONE, createPartitions(active, "foo", 3, true, false));
            assertEquals(State.NOT_DRAINING, state(active, topicId, 2));
            assertEquals(State.NOT_DRAINING, state(active, topicId, 1));
            assertEquals(sealedPartition, partition(active, topicId, 2));
            // The reopened partitions are not removed by a report that their leader sends late.
            assertEquals(Errors.INVALID_REQUEST, reportFinalOffset(active, topicId, 2, 20L));
            runCheck(active);
            assertNotNull(partition(active, topicId, 2));

            // Without the reopen-only restriction, the removed ID is created again.
            assertEquals(Errors.NONE, createPartitions(active, "foo", 4, false, false));
            assertEquals(30L, partition(active, topicId, 3).startOffset);
            assertEquals(1, partition(active, topicId, 3).startLeaderEpoch);
        }
    }

    // ---- the metadata version

    @Test
    void testDeletePartitionsNeedsTheMetadataVersionThatSupportsIt() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv, OptionalLong.of(CHECK_INTERVAL_MS), MetadataVersion.IBP_4_5_IV1)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid topicId = createImmediateTopic(active, "foo", 3);
            long offsetBefore = lastOffset(clientEnv);
            assertEquals(Errors.UNSUPPORTED_VERSION, deletePartitions(active, "foo", 2, false));
            assertEquals(Errors.UNSUPPORTED_VERSION, deletePartitions(active, "foo", 2, true));
            assertEquals(offsetBefore, lastOffset(clientEnv));
            assertNull(drain(active, topicId, 2));

            // The cluster is upgraded, and the same request is accepted.
            UpdateFeaturesRequestData upgrade = new UpdateFeaturesRequestData();
            upgrade.featureUpdates().add(new UpdateFeaturesRequestData.FeatureUpdateKey()
                .setFeature(MetadataVersion.FEATURE_NAME)
                .setMaxVersionLevel(MetadataVersion.IBP_4_5_IV2.featureLevel())
                .setUpgradeType(FeatureUpdate.UpgradeType.UPGRADE.code()));
            assertEquals(Errors.NONE.code(), active.updateFeatures(ANONYMOUS_CONTEXT, upgrade).get().errorCode());
            assertEquals(Errors.NONE, deletePartitions(active, "foo", 2, false));
            assertEquals(State.WRITES_FENCED, state(active, topicId, 2));
        }
    }
}
