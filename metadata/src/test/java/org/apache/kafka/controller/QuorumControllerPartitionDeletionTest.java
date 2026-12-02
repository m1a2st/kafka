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
import org.apache.kafka.common.message.BrokerHeartbeatRequestData;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData;
import org.apache.kafka.common.message.CreatePartitionsRequestData.CreatePartitionsTopic;
import org.apache.kafka.common.message.CreateTopicsRequestData;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopic;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopicConfig;
import org.apache.kafka.common.message.CreateTopicsResponseData.CreatableTopicResult;
import org.apache.kafka.common.message.DeletePartitionsRequestData.DeletePartitionsTopic;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.metadata.FakeKafkaConfigSchema;
import org.apache.kafka.metadata.KafkaConfigSchema;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.controller.ControllerRequestContextUtil.ANONYMOUS_CONTEXT;
import static org.apache.kafka.controller.ControllerRequestContextUtil.anonymousContextFor;
import static org.apache.kafka.controller.QuorumControllerIntegrationTestUtils.forceRenounce;
import static org.apache.kafka.controller.QuorumControllerIntegrationTestUtils.registerBrokersAndUnfence;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Partition deletion through a quorum of controllers: real metadata log offsets, the periodic removal task, and
 * controller failover.
 */
@Timeout(120)
class QuorumControllerPartitionDeletionTest {
    private static final long REMOVAL_INTERVAL_MS = 30_000L;

    private final MockTime time = new MockTime();
    private Map<Integer, Long> brokerEpochs;
    private int markers = 0;

    private static KafkaConfigSchema configSchema() {
        Map<ConfigResource.Type, ConfigDef> configs = new HashMap<>(FakeKafkaConfigSchema.CONFIGS);
        configs.put(ConfigResource.Type.TOPIC, new ConfigDef(FakeKafkaConfigSchema.CONFIGS.get(ConfigResource.Type.TOPIC))
            .define(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, ConfigDef.Type.LONG,
                TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_DEFAULT, ConfigDef.Range.atLeast(0), ConfigDef.Importance.MEDIUM, ""));
        return new KafkaConfigSchema(configs, FakeKafkaConfigSchema.SYNONYMS);
    }

    private QuorumControllerTestEnv newEnv(MockRaftClientTestEnv clientEnv) throws Exception {
        // The clock only moves when a test moves it, so broker sessions never expire on their own.
        return new QuorumControllerTestEnv.Builder(clientEnv)
            .setSessionTimeoutMillis(OptionalLong.of(TimeUnit.DAYS.toMillis(1)))
            .setControllerBuilderInitializer(builder -> builder.setTime(time).setConfigSchema(configSchema()))
            .build();
    }

    /**
     * Create a topic whose drain timeout is zero, so that its drains expire as soon as they start.
     */
    private static Uuid createTopic(QuorumController active, String name, int numPartitions) throws Exception {
        CreatableTopic topic = new CreatableTopic().setName(name).setNumPartitions(numPartitions)
            .setReplicationFactor((short) 2);
        topic.configs().add(new CreatableTopicConfig().setName(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG).setValue("0"));
        CreateTopicsRequestData request = new CreateTopicsRequestData();
        request.topics().add(topic);
        CreatableTopicResult result = active.createTopics(ANONYMOUS_CONTEXT, request, Set.of(name), false)
            .get().topics().find(name);
        assertEquals(Errors.NONE, Errors.forCode(result.errorCode()), result.errorMessage());
        return result.topicId();
    }

    private static void deletePartitions(QuorumController active, String name, int count, boolean force) throws Exception {
        var results = active.deletePartitions(anonymousContextFor(ApiKeys.DELETE_PARTITIONS),
            List.of(new DeletePartitionsTopic().setName(name).setCount(count).setForce(force)), false).get();
        assertEquals(Errors.NONE, Errors.forCode(results.get(0).errorCode()), results.get(0).errorMessage());
    }

    private static void createPartitions(QuorumController active, String name, int count) throws Exception {
        var results = active.createPartitions(anonymousContextFor(ApiKeys.CREATE_PARTITIONS),
            List.of(new CreatePartitionsTopic().setName(name).setCount(count).setAssignments(null)), false).get();
        assertEquals(Errors.NONE, Errors.forCode(results.get(0).errorCode()), results.get(0).errorMessage());
    }

    private static PartitionRegistration partition(QuorumController controller, Uuid topicId, int partitionId) throws Exception {
        return controller.appendReadEvent("getPartition", OptionalLong.empty(),
            () -> controller.replicationControl().getPartition(topicId, partitionId)).get();
    }

    private Errors confirm(
        QuorumController active,
        int brokerId,
        Uuid topicId,
        int partitionId,
        PartitionRegistration evaluated,
        long metadataOffset
    ) throws Exception {
        ConfirmPartitionDrainRequestData request = new ConfirmPartitionDrainRequestData()
            .setBrokerId(brokerId).setBrokerEpoch(brokerEpochs.get(brokerId));
        request.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(topicId).setPartitions(List.of(
            new ConfirmPartitionDrainRequestData.PartitionData().setPartitionIndex(partitionId)
                .setLeaderEpoch(evaluated.leaderEpoch).setPartitionEpoch(evaluated.partitionEpoch)
                .setMetadataOffset(metadataOffset))));
        var response = active.confirmPartitionDrain(anonymousContextFor(ApiKeys.CONFIRM_PARTITION_DRAIN), request).get();
        assertEquals(Errors.NONE.code(), response.errorCode());
        return Errors.forCode(response.topics().get(0).partitions().get(0).errorCode());
    }

    /**
     * The offset of the last record in the log. The mock Raft client reports it as its high watermark.
     */
    private static long lastOffset(MockRaftClientTestEnv clientEnv) {
        return clientEnv.activeRaftClient().get().highWatermark().getAsLong();
    }

    /**
     * Confirm the partition as its current leader would after applying all the metadata written so far.
     */
    private Errors confirm(QuorumController active, Uuid topicId, int partitionId) throws Exception {
        PartitionRegistration current = partition(active, topicId, partitionId);
        return confirm(active, current.leader, topicId, partitionId, current, Long.MAX_VALUE);
    }

    /**
     * Let the periodic removal task run once on the active controller. A forced drain of a marker topic shows
     * that the task has run, which makes it possible to assert that the task left some other partition alone.
     */
    private void runRemovalTask(QuorumController active) throws Exception {
        String marker = "marker-" + markers++;
        Uuid markerId = createTopic(active, marker, 2);
        deletePartitions(active, marker, 1, true);
        // A zero timeout expires on the wall clock, which the mock clock does not control.
        Thread.sleep(2);
        TestUtils.waitForCondition(() -> {
            time.sleep(REMOVAL_INTERVAL_MS + 1);
            return partition(active, markerId, 1) == null;
        }, "The periodic task did not remove the forced drain of " + marker);
    }

    @Test
    void testDrainedPartitionsAreRemovedByThePeriodicTaskAndRecreated() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(3).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid topicId = createTopic(active, "foo", 3);
            PartitionRegistration retained = partition(active, topicId, 0);
            int removedLeaderEpoch = partition(active, topicId, 2).leaderEpoch;

            deletePartitions(active, "foo", 1, false);
            runRemovalTask(active);
            assertNotNull(partition(active, topicId, 2), "An expired drain was removed without its leader's confirmation");

            // The tail goes first, and partition 1 stays until its own leader confirms.
            assertEquals(Errors.NONE, confirm(active, topicId, 2));
            runRemovalTask(active);
            assertNull(partition(active, topicId, 2));
            assertNotNull(partition(active, topicId, 1));
            assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION,
                confirm(active, 0, topicId, 2, retained, Long.MAX_VALUE));

            assertEquals(Errors.NONE, confirm(active, topicId, 1));
            runRemovalTask(active);
            assertNull(partition(active, topicId, 1));
            assertEquals(retained, partition(active, topicId, 0));

            createPartitions(active, "foo", 3);
            for (int partitionId = 1; partitionId < 3; partitionId++) {
                PartitionRegistration recreated = partition(active, topicId, partitionId);
                assertTrue(recreated.startLeaderEpoch > removedLeaderEpoch);
                assertEquals(recreated.startLeaderEpoch, recreated.leaderEpoch);
            }
            // The standby controllers reach the same state from the log.
            for (QuorumController controller : controlEnv.controllers()) {
                TestUtils.waitForCondition(
                    () -> partition(active, topicId, 2).equals(partition(controller, topicId, 2)),
                    "Controller " + controller.nodeId() + " did not replay the recreated partition");
            }
        }
    }

    @Test
    void testConfirmationMustCoverTheDrainRecordInTheLog() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid topicId = createTopic(active, "foo", 2);
            long offsetBeforeDrain = lastOffset(clientEnv);
            deletePartitions(active, "foo", 1, false);
            long offsetAfterDrain = lastOffset(clientEnv);
            PartitionRegistration current = partition(active, topicId, 1);

            // The leader evaluated the partition with metadata from before the drain started.
            assertEquals(Errors.INVALID_UPDATE_VERSION,
                confirm(active, current.leader, topicId, 1, current, offsetBeforeDrain));
            runRemovalTask(active);
            assertNotNull(partition(active, topicId, 1));

            assertTrue(offsetAfterDrain > offsetBeforeDrain);
            assertEquals(Errors.NONE, confirm(active, current.leader, topicId, 1, current, offsetAfterDrain));
            runRemovalTask(active);
            assertNull(partition(active, topicId, 1));
        }
    }

    @Test
    void testConfirmationSurvivesControllerFailover() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(3).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController first = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(first, 2);
            Uuid topicId = createTopic(first, "foo", 3);
            deletePartitions(first, "foo", 1, false);
            assertEquals(Errors.NONE, confirm(first, topicId, 2));

            forceRenounce(first);
            QuorumController second = controlEnv.activeController(true);
            assertNotNull(partition(second, topicId, 2));

            // The new active controller removes the confirmed partition without hearing from its leader again,
            // and still waits for the partition that nobody confirmed.
            runRemovalTask(second);
            assertNull(partition(second, topicId, 2));
            assertNotNull(partition(second, topicId, 1));

            assertEquals(Errors.NONE, confirm(second, topicId, 1));
            runRemovalTask(second);
            assertNull(partition(second, topicId, 1));
        }
    }

    @Test
    void testLeaderFailureVoidsItsConfirmation() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 3);
            Uuid topicId = createTopic(active, "foo", 2);
            deletePartitions(active, "foo", 1, false);
            PartitionRegistration confirmed = partition(active, topicId, 1);
            int oldLeader = confirmed.leader;
            assertEquals(Errors.NONE, confirm(active, topicId, 1));

            // The leader asks to be fenced, and the other replica takes over before the removal task runs.
            active.processBrokerHeartbeat(ANONYMOUS_CONTEXT, new BrokerHeartbeatRequestData().setBrokerId(oldLeader)
                .setBrokerEpoch(brokerEpochs.get(oldLeader)).setCurrentMetadataOffset(100000L).setWantFence(true)).get();
            PartitionRegistration afterFailover = partition(active, topicId, 1);
            assertNotEquals(oldLeader, afterFailover.leader);
            runRemovalTask(active);
            assertNotNull(partition(active, topicId, 1), "The partition was removed on the word of a leader that is gone");

            assertEquals(Errors.FENCED_LEADER_EPOCH, confirm(active, oldLeader, topicId, 1, confirmed, Long.MAX_VALUE));
            assertEquals(Errors.INVALID_REQUEST, confirm(active, oldLeader, topicId, 1, afterFailover, Long.MAX_VALUE));

            assertEquals(Errors.NONE, confirm(active, topicId, 1));
            runRemovalTask(active);
            assertNull(partition(active, topicId, 1));
        }
    }

    @Test
    void testConfirmationWithAStaleBrokerEpochFailsTheRequest() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid topicId = createTopic(active, "foo", 2);
            deletePartitions(active, "foo", 1, false);
            PartitionRegistration current = partition(active, topicId, 1);
            brokerEpochs.put(current.leader, brokerEpochs.get(current.leader) - 1);

            ExecutionException e = assertThrows(ExecutionException.class, () -> confirm(active, topicId, 1));
            assertInstanceOf(StaleBrokerEpochException.class, e.getCause());
            runRemovalTask(active);
            assertNotNull(partition(active, topicId, 1));
        }
    }

    @Test
    void testTopicDeletionDuringDrainLeavesNothingForTheRemovalTask() throws Throwable {
        try (
            MockRaftClientTestEnv clientEnv = new MockRaftClientTestEnv.Builder(1).build();
            QuorumControllerTestEnv controlEnv = newEnv(clientEnv)
        ) {
            QuorumController active = controlEnv.activeController(true);
            brokerEpochs = registerBrokersAndUnfence(active, 2);
            Uuid topicId = createTopic(active, "foo", 3);
            deletePartitions(active, "foo", 1, false);
            assertEquals(Errors.NONE, confirm(active, topicId, 2));

            assertEquals(Errors.NONE, active.deleteTopics(anonymousContextFor(ApiKeys.DELETE_TOPICS), Set.of(topicId))
                .get().get(topicId).error());
            // The task keeps working for other topics after the drains of a deleted topic are gone.
            runRemovalTask(active);
            runRemovalTask(active);
            assertNull(partition(active, topicId, 2));
        }
    }
}
