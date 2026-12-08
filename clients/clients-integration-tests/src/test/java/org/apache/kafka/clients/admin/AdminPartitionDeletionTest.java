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
package org.apache.kafka.clients.admin;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.ElectionType;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicCollection;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.ElectionNotNeededException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.clients.PartitionDeletionTestUtils.CHECK_INTERVAL_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.WAIT_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.beginningOffset;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.committedOffsets;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.createTopic;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.decreaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.describe;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.endOffset;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.increaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.latest;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.leaderEpoch;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.partition;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.produce;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.producer;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.range;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.validateDecreaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForActive;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainState;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForPartitionCount;
import static org.apache.kafka.common.PartitionDrainState.CONFIRMED;
import static org.apache.kafka.common.PartitionDrainState.NOT_DRAINING;
import static org.apache.kafka.common.PartitionDrainState.WRITES_FENCED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What the other Admin operations do when they are aimed at a partition that is draining, has been removed, or
 * has been created again.
 */
@ClusterTestDefaults(
    types = {Type.KRAFT},
    brokers = 2,
    serverProperties = {
        @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        @ClusterConfigProperty(key = "offsets.topic.replication.factor", value = "1"),
        @ClusterConfigProperty(key = "offsets.topic.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.replication.factor", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.min.isr", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "partition.drain.check.interval.ms", value = CHECK_INTERVAL_MS)
    }
)
public class AdminPartitionDeletionTest {
    private static final String TOPIC = "admin-lifecycle";
    private static final TopicPartition RETAINED = new TopicPartition(TOPIC, 0);
    private static final TopicPartition TAIL = new TopicPartition(TOPIC, 2);
    // Four records, the record of the transaction that holds up the drain, and the marker that ends it.
    private static final long TAIL_FINAL_OFFSET = 6L;

    /**
     * An Admin client whose calls give up quickly, so that an operation that can never succeed is noticed.
     */
    private static Admin admin(ClusterInstance cluster) {
        return cluster.admin(Map.of(
            AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 15000,
            AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000));
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(420)
    public void adminOperationsOnDrainingRemovedAndRecreatedPartitions(ClusterInstance cluster) throws Exception {
        try (Admin admin = admin(cluster);
             Producer<String, String> producer = producer(cluster);
             Producer<String, String> blocker = producer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "admin-lifecycle-blocker"))) {
            createTopic(admin, TOPIC, 3, 2, 0L, 0L);
            Uuid topicId = describe(admin, TOPIC).topicId();
            produce(producer, TOPIC, range(0, 3), "value", 4);
            int removedLeaderEpoch = leaderEpoch(admin, TOPIC, 2);

            // An unresolved transaction keeps the tail draining while it is examined.
            blocker.initTransactions();
            blocker.beginTransaction();
            blocker.send(new ProducerRecord<>(TOPIC, 2, "key", "unresolved")).get(20, TimeUnit.SECONDS);
            decreaseTo(admin, TOPIC, 2);
            waitForDrainState(admin, TOPIC, 2, WRITES_FENCED);
            verifyOperationsOnADrainingPartition(admin, topicId);

            blocker.abortTransaction();
            waitForPartitionCount(admin, TOPIC, 2);
            verifyOperationsOnARemovedPartition(admin, topicId);

            increaseTo(admin, TOPIC, 3);
            waitForActive(admin, TOPIC, 3);
            // The recreated partition is empty, and its offsets and leader epochs continue after the removed data.
            TestUtils.waitForCondition(() -> endOffset(admin, TOPIC, 2) == TAIL_FINAL_OFFSET, WAIT_MS,
                "The recreated partition must start at the final offset of the removed one");
            assertTrue(latest(admin, TOPIC, 2).leaderEpoch().orElseThrow() > removedLeaderEpoch);
            assertEquals(TAIL_FINAL_OFFSET, beginningOffset(admin, TOPIC, 2));
            assertTrue(admin.describeProducers(List.of(TAIL)).partitionResult(TAIL).get(20, TimeUnit.SECONDS)
                .activeProducers().isEmpty(), "A recreated partition has no producer state");
            assertEquals(NOT_DRAINING, partition(admin, TOPIC, 2).drainState());
            assertEquals(2, partition(admin, TOPIC, 2).replicas().size());
            admin.alterConsumerGroupOffsets("admin-recreated-group", Map.of(TAIL, new OffsetAndMetadata(TAIL_FINAL_OFFSET)))
                .all().get(20, TimeUnit.SECONDS);
            // The group that had recorded the end of the removed partition still has that position.
            assertEquals(TAIL_FINAL_OFFSET, committedOffsets(admin, "admin-end-group").get(TAIL).offset());
            assertEquals(TAIL_FINAL_OFFSET, produce(producer, TOPIC, 2, "recreated"));
        }
    }

    /**
     * A draining partition is still a partition: it can be looked up, trimmed, have offsets set against it, take
     * part in leader elections and be reassigned, and nothing that only validates changes it.
     */
    private static void verifyOperationsOnADrainingPartition(Admin admin, Uuid topicId) throws Exception {
        assertEquals(5L, endOffset(admin, TOPIC, 2));
        assertEquals(0L, beginningOffset(admin, TOPIC, 2));
        assertTrue(admin.listOffsets(Map.of(TAIL, OffsetSpec.maxTimestamp())).partitionResult(TAIL).get(20, TimeUnit.SECONDS).offset() >= 0L);

        TopicDescription byId = admin.describeTopics(TopicCollection.ofTopicIds(List.of(topicId))).allTopicIds()
            .get(20, TimeUnit.SECONDS).get(topicId);
        assertEquals(3, byId.partitions().size());
        assertTrue(byId.partitions().get(2).isDraining());
        assertFalse(byId.partitions().get(0).isDraining());
        assertTrue(partition(admin, TOPIC, 2).drainDeadlineMs().isPresent());
        assertTrue(partition(admin, TOPIC, 2).drainWriteFenceMs().isPresent());

        assertEquals(2L, admin.deleteRecords(Map.of(TAIL, RecordsToDelete.beforeOffset(2L))).lowWatermarks().get(TAIL)
            .get(20, TimeUnit.SECONDS).lowWatermark());
        assertEquals(2L, beginningOffset(admin, TOPIC, 2));

        admin.alterConsumerGroupOffsets("admin-draining-group", Map.of(TAIL, new OffsetAndMetadata(3L), RETAINED, new OffsetAndMetadata(1L)))
            .all().get(20, TimeUnit.SECONDS);
        assertEquals(3L, committedOffsets(admin, "admin-draining-group").get(TAIL).offset());
        // This group records the offset at which the partition will have ended.
        admin.alterConsumerGroupOffsets("admin-end-group", Map.of(TAIL, new OffsetAndMetadata(TAIL_FINAL_OFFSET)))
            .all().get(20, TimeUnit.SECONDS);

        assertEquals(1, admin.describeProducers(List.of(TAIL)).partitionResult(TAIL).get(20, TimeUnit.SECONDS).activeProducers().stream()
            .filter(producer -> producer.currentTransactionStartOffset().isPresent()).count(),
            "The unresolved transaction is visible to the operator");
        assertTrue(admin.describeLogDirs(List.of(0, 1)).allDescriptions().get(20, TimeUnit.SECONDS).values().stream()
            .allMatch(dirs -> dirs.values().stream().anyMatch(dir -> dir.replicaInfos().containsKey(TAIL))));

        Optional<Throwable> election = admin.electLeaders(ElectionType.PREFERRED, Set.of(TAIL)).partitions()
            .get(20, TimeUnit.SECONDS).get(TAIL);
        assertTrue(election.isEmpty() || election.get() instanceof ElectionNotNeededException,
            "A preferred leader election of a draining partition failed: " + election);

        // A draining partition can be reassigned. It stays draining, with the times it was given.
        long deadline = partition(admin, TOPIC, 2).drainDeadlineMs().orElseThrow();
        List<Integer> reversed = partition(admin, TOPIC, 2).replicas().stream().map(Node::id).sorted((a, b) -> b - a).toList();
        List<Integer> target = reversed.equals(partition(admin, TOPIC, 2).replicas().stream().map(Node::id).toList()) ?
            List.of(reversed.get(1), reversed.get(0)) : reversed;
        admin.alterPartitionReassignments(Map.of(TAIL, Optional.of(new NewPartitionReassignment(target))))
            .all().get(20, TimeUnit.SECONDS);
        TestUtils.waitForCondition(() ->
            partition(admin, TOPIC, 2).replicas().stream().map(Node::id).toList().equals(target) &&
                admin.listPartitionReassignments().reassignments().get(20, TimeUnit.SECONDS).isEmpty(),
            WAIT_MS, "The reassignment of the draining partition must complete");
        assertEquals(WRITES_FENCED, partition(admin, TOPIC, 2).drainState());

        // Requests that only validate leave the drain as it is, as does a change to the drain interval.
        admin.createPartitions(Map.of(TOPIC, NewPartitions.increaseTo(3)), new CreatePartitionsOptions().validateOnly(true))
            .all().get(20, TimeUnit.SECONDS);
        validateDecreaseTo(admin, TOPIC, 1);
        admin.incrementalAlterConfigs(Map.of(new ConfigResource(ConfigResource.Type.TOPIC, TOPIC), List.of(
            new AlterConfigOp(new ConfigEntry(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "600000"), AlterConfigOp.OpType.SET))))
            .all().get(20, TimeUnit.SECONDS);
        TopicDescription unchanged = describe(admin, TOPIC);
        assertEquals(List.of(false, false, true), unchanged.partitions().stream().map(TopicPartitionInfo::isDraining).toList());
        assertEquals(deadline, unchanged.partitions().get(2).drainDeadlineMs().orElseThrow());
    }

    /**
     * Operations aimed at a removed partition fail, promptly and for that partition only.
     */
    private static void verifyOperationsOnARemovedPartition(Admin admin, Uuid topicId) throws Exception {
        TopicDescription byId = admin.describeTopics(TopicCollection.ofTopicIds(List.of(topicId))).allTopicIds()
            .get(20, TimeUnit.SECONDS).get(topicId);
        assertEquals(List.of(0, 1), byId.partitions().stream().map(TopicPartitionInfo::partition).toList());
        assertFalse(byId.partitions().stream().anyMatch(TopicPartitionInfo::isDraining));
        assertTrue(admin.listPartitionReassignments().reassignments().get(20, TimeUnit.SECONDS).isEmpty());

        Map<String, Callable<Object>> operations = new HashMap<>();
        operations.put("listOffsets", () -> admin.listOffsets(Map.of(TAIL, OffsetSpec.latest())).partitionResult(TAIL).get());
        operations.put("deleteRecords", () -> admin.deleteRecords(Map.of(TAIL, RecordsToDelete.beforeOffset(1L))).lowWatermarks().get(TAIL).get());
        operations.put("describeProducers", () -> admin.describeProducers(List.of(TAIL)).partitionResult(TAIL).get());
        operations.put("alterPartitionReassignments", () -> admin.alterPartitionReassignments(
            Map.of(TAIL, Optional.of(new NewPartitionReassignment(List.of(1, 0))))).all().get());
        // An offset above the one at which the partition ended can only belong to a partition that exists.
        operations.put("alterConsumerGroupOffsets", () -> admin.alterConsumerGroupOffsets("admin-removed-group",
            Map.of(TAIL, new OffsetAndMetadata(TAIL_FINAL_OFFSET + 1))).partitionResult(TAIL).get());
        for (Map.Entry<String, Callable<Object>> operation : operations.entrySet()) {
            long start = System.currentTimeMillis();
            ExecutionException e = assertThrows(ExecutionException.class, () -> operation.getValue().call(),
                operation.getKey() + " must not succeed for a removed partition");
            assertTrue(e.getCause() instanceof UnknownTopicOrPartitionException || e.getCause() instanceof TimeoutException,
                operation.getKey() + " failed with " + e.getCause());
            assertTrue(System.currentTimeMillis() - start < 30000, operation.getKey() + " took too long to fail");
        }
        Optional<Throwable> election = admin.electLeaders(ElectionType.PREFERRED, Set.of(TAIL)).partitions()
            .get(20, TimeUnit.SECONDS).get(TAIL);
        assertInstanceOf(UnknownTopicOrPartitionException.class, election.orElseThrow());

        // The offset that was set in the middle of the partition was cleaned up with it. The offset at which
        // the partition ended is kept, and so are the offsets of the other partitions.
        TestUtils.waitForCondition(() -> committedOffsets(admin, "admin-draining-group").keySet().equals(Set.of(RETAINED)),
            WAIT_MS, "Offsets of the removed partition must be cleaned up");
        assertEquals(TAIL_FINAL_OFFSET, committedOffsets(admin, "admin-end-group").get(TAIL).offset());
        assertFalse(committedOffsets(admin, "admin-removed-group").containsKey(TAIL));
        // The final offset itself can still be set for the removed partition, and is kept like the other one.
        // It can also be deleted again.
        admin.alterConsumerGroupOffsets("admin-removed-group", Map.of(TAIL, new OffsetAndMetadata(TAIL_FINAL_OFFSET)))
            .all().get(20, TimeUnit.SECONDS);
        assertEquals(TAIL_FINAL_OFFSET, committedOffsets(admin, "admin-removed-group").get(TAIL).offset());
        admin.deleteConsumerGroupOffsets("admin-removed-group", Set.of(TAIL)).all().get(20, TimeUnit.SECONDS);
        assertFalse(committedOffsets(admin, "admin-removed-group").containsKey(TAIL));
        assertEquals(4L, endOffset(admin, TOPIC, 0));
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(420)
    public void operatorCanAbortATransactionThatHoldsUpADrain(ClusterInstance cluster) throws Exception {
        String control = "admin-hanging-control";
        try (Admin admin = admin(cluster)) {
            createTopic(admin, TOPIC, 3, 2, 0L, 0L);
            createTopic(admin, control, 2, 2, 0L, 0L);
            // The producer writes to the tail inside a transaction and then disappears without finishing it. Its
            // transaction timeout is long, so the coordinator will not clean up after it for a long time.
            Producer<String, String> crashed = producer(cluster, Map.of(
                ProducerConfig.TRANSACTIONAL_ID_CONFIG, "admin-hanging-transaction",
                ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 600000));
            crashed.initTransactions();
            crashed.beginTransaction();
            crashed.send(new ProducerRecord<>(TOPIC, 2, "key", "abandoned")).get(20, TimeUnit.SECONDS);
            crashed.close(Duration.ZERO);

            admin.deletePartitions(Map.of(
                TOPIC, PartitionsToDelete.decreaseTo(2),
                control, PartitionsToDelete.decreaseTo(1))).all().get(20, TimeUnit.SECONDS);
            waitForPartitionCount(admin, control, 1);
            // The description names the step at which the drain is stuck: the leader has not confirmed.
            assertEquals(WRITES_FENCED, waitForDrainState(admin, TOPIC, 2, WRITES_FENCED, CONFIRMED).drainState(),
                "The abandoned transaction must hold up the removal");

            // The operator finds the transaction on the draining partition and aborts it there.
            ProducerState abandoned = admin.describeProducers(List.of(TAIL)).partitionResult(TAIL).get(20, TimeUnit.SECONDS)
                .activeProducers().stream().filter(producer -> producer.currentTransactionStartOffset().isPresent())
                .findFirst().orElseThrow();
            admin.abortTransaction(new AbortTransactionSpec(TAIL, abandoned.producerId(), (short) abandoned.producerEpoch(),
                abandoned.coordinatorEpoch().orElse(0))).all().get(20, TimeUnit.SECONDS);
            waitForPartitionCount(admin, TOPIC, 2);
        }
    }
}
