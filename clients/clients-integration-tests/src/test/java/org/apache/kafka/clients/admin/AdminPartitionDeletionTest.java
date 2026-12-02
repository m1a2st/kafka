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
import org.apache.kafka.common.TopicCollection;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.ElectionNotNeededException;
import org.apache.kafka.common.errors.PartitionOperationInProgressException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.serialization.StringSerializer;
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
        @ClusterConfigProperty(key = "partition.drain.confirmation.interval.ms", value = "200")
    }
)
public class AdminPartitionDeletionTest {
    private static final String TOPIC = "admin-lifecycle";
    private static final TopicPartition RETAINED = new TopicPartition(TOPIC, 0);
    private static final TopicPartition TAIL = new TopicPartition(TOPIC, 2);

    /**
     * An Admin client whose calls give up quickly, so that an operation that can never succeed is noticed.
     */
    private static Admin admin(ClusterInstance cluster) {
        return cluster.admin(Map.of(
            AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 15000,
            AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000));
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2)
    @Timeout(420)
    public void adminOperationsOnDrainingRemovedAndRecreatedPartitions(ClusterInstance cluster) throws Exception {
        try (Admin admin = admin(cluster);
             Producer<String, String> producer = stringProducer(cluster, Map.of());
             Producer<String, String> blocker = stringProducer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "admin-lifecycle-blocker"))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 3, (short) 2)
                .configs(Map.of(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0")))).all().get(20, TimeUnit.SECONDS);
            Uuid topicId = describe(admin).topicId();
            for (int partition = 0; partition < 3; partition++) {
                for (int i = 0; i < 4; i++) {
                    producer.send(new ProducerRecord<>(TOPIC, partition, "key", "value-" + i)).get(20, TimeUnit.SECONDS);
                }
            }
            int removedLeaderEpoch = admin.listOffsets(Map.of(TAIL, OffsetSpec.latest())).partitionResult(TAIL)
                .get(20, TimeUnit.SECONDS).leaderEpoch().orElseThrow();

            // An unresolved transaction keeps the tail draining while it is examined.
            blocker.initTransactions();
            blocker.beginTransaction();
            blocker.send(new ProducerRecord<>(TOPIC, 2, "key", "unresolved")).get(20, TimeUnit.SECONDS);
            admin.deletePartitions(Map.of(TOPIC, 2)).all().get(20, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> describe(admin).partitions().get(2).isDraining(), 30000, "Expected a draining tail");
            verifyOperationsOnADrainingPartition(admin, topicId);

            blocker.abortTransaction();
            TestUtils.waitForCondition(() -> describe(admin).partitions().size() == 2, 90000, "Expected the tail to be removed");
            verifyOperationsOnARemovedPartition(admin, topicId);

            admin.createPartitions(Map.of(TOPIC, NewPartitions.increaseTo(3))).all().get(20, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> describe(admin).partitions().size() == 3, 30000, "Expected the tail to be recreated");
            // The recreated partition answers every lookup as a new, empty partition.
            var latest = admin.listOffsets(Map.of(TAIL, OffsetSpec.latest())).partitionResult(TAIL).get(20, TimeUnit.SECONDS);
            assertEquals(0L, latest.offset());
            assertTrue(latest.leaderEpoch().orElseThrow() > removedLeaderEpoch);
            assertEquals(0L, admin.listOffsets(Map.of(TAIL, OffsetSpec.earliest())).partitionResult(TAIL)
                .get(20, TimeUnit.SECONDS).offset());
            assertTrue(admin.describeProducers(List.of(TAIL)).partitionResult(TAIL).get(20, TimeUnit.SECONDS)
                .activeProducers().isEmpty(), "A recreated partition has no producer state");
            assertFalse(describe(admin).partitions().get(2).isDraining());
            assertEquals(2, describe(admin).partitions().get(2).replicas().size());
            admin.alterConsumerGroupOffsets("admin-recreated-group", Map.of(TAIL, new OffsetAndMetadata(0L)))
                .all().get(20, TimeUnit.SECONDS);
        }
    }

    /**
     * A draining partition is still a partition: it can be looked up, trimmed, have offsets set against it, and
     * take part in leader elections. What it cannot do is move, and nothing that only validates changes it.
     */
    private static void verifyOperationsOnADrainingPartition(Admin admin, Uuid topicId) throws Exception {
        assertEquals(5L, admin.listOffsets(Map.of(TAIL, OffsetSpec.latest())).partitionResult(TAIL).get(20, TimeUnit.SECONDS).offset());
        assertEquals(0L, admin.listOffsets(Map.of(TAIL, OffsetSpec.earliest())).partitionResult(TAIL).get(20, TimeUnit.SECONDS).offset());
        assertTrue(admin.listOffsets(Map.of(TAIL, OffsetSpec.maxTimestamp())).partitionResult(TAIL).get(20, TimeUnit.SECONDS).offset() >= 0L);

        TopicDescription byId = admin.describeTopics(TopicCollection.ofTopicIds(List.of(topicId))).allTopicIds()
            .get(20, TimeUnit.SECONDS).get(topicId);
        assertEquals(3, byId.partitions().size());
        assertTrue(byId.partitions().get(2).isDraining());
        assertFalse(byId.partitions().get(0).isDraining());
        assertTrue(describe(admin).partitions().get(2).drainDeadlineMs().isPresent());

        assertEquals(2L, admin.deleteRecords(Map.of(TAIL, RecordsToDelete.beforeOffset(2L))).lowWatermarks().get(TAIL)
            .get(20, TimeUnit.SECONDS).lowWatermark());
        assertEquals(2L, admin.listOffsets(Map.of(TAIL, OffsetSpec.earliest())).partitionResult(TAIL).get(20, TimeUnit.SECONDS).offset());

        admin.alterConsumerGroupOffsets("admin-draining-group", Map.of(TAIL, new OffsetAndMetadata(3L), RETAINED, new OffsetAndMetadata(1L)))
            .all().get(20, TimeUnit.SECONDS);
        assertEquals(3L, admin.listConsumerGroupOffsets("admin-draining-group").partitionsToOffsetAndMetadata()
            .get(20, TimeUnit.SECONDS).get(TAIL).offset());

        assertEquals(1, admin.describeProducers(List.of(TAIL)).partitionResult(TAIL).get(20, TimeUnit.SECONDS).activeProducers().stream()
            .filter(producer -> producer.currentTransactionStartOffset().isPresent()).count(),
            "The unresolved transaction is visible to the operator");
        assertTrue(admin.describeLogDirs(List.of(0, 1)).allDescriptions().get(20, TimeUnit.SECONDS).values().stream()
            .allMatch(dirs -> dirs.values().stream().anyMatch(dir -> dir.replicaInfos().containsKey(TAIL))));

        Optional<Throwable> election = admin.electLeaders(ElectionType.PREFERRED, Set.of(TAIL)).partitions()
            .get(20, TimeUnit.SECONDS).get(TAIL);
        assertTrue(election.isEmpty() || election.get() instanceof ElectionNotNeededException,
            "A preferred leader election of a draining partition failed: " + election);

        ExecutionException moved = assertThrows(ExecutionException.class, () -> admin.alterPartitionReassignments(
            Map.of(TAIL, Optional.of(new NewPartitionReassignment(List.of(1, 0))))).all().get(20, TimeUnit.SECONDS));
        assertInstanceOf(PartitionOperationInProgressException.class, moved.getCause());

        // Requests that only validate leave the drain as it is, as does a change to the timeout.
        long deadline = describe(admin).partitions().get(2).drainDeadlineMs().orElseThrow();
        admin.createPartitions(Map.of(TOPIC, NewPartitions.increaseTo(3)), new CreatePartitionsOptions().validateOnly(true))
            .all().get(20, TimeUnit.SECONDS);
        admin.deletePartitions(Map.of(TOPIC, 1), new DeletePartitionsOptions().validateOnly(true).force(true))
            .all().get(20, TimeUnit.SECONDS);
        admin.incrementalAlterConfigs(Map.of(new ConfigResource(ConfigResource.Type.TOPIC, TOPIC), List.of(
            new AlterConfigOp(new ConfigEntry(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "600000"), AlterConfigOp.OpType.SET))))
            .all().get(20, TimeUnit.SECONDS);
        TopicDescription unchanged = describe(admin);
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

        Map<String, Callable<Object>> operations = new HashMap<>();
        operations.put("listOffsets", () -> admin.listOffsets(Map.of(TAIL, OffsetSpec.latest())).partitionResult(TAIL).get());
        operations.put("deleteRecords", () -> admin.deleteRecords(Map.of(TAIL, RecordsToDelete.beforeOffset(1L))).lowWatermarks().get(TAIL).get());
        operations.put("describeProducers", () -> admin.describeProducers(List.of(TAIL)).partitionResult(TAIL).get());
        operations.put("alterPartitionReassignments", () -> admin.alterPartitionReassignments(
            Map.of(TAIL, Optional.of(new NewPartitionReassignment(List.of(1, 0))))).all().get());
        operations.put("alterConsumerGroupOffsets", () -> admin.alterConsumerGroupOffsets("admin-removed-group",
            Map.of(TAIL, new OffsetAndMetadata(1L))).partitionResult(TAIL).get());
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

        // The offsets that were set while the partition was draining were cleaned up with it; the others remain.
        TestUtils.waitForCondition(() -> admin.listConsumerGroupOffsets("admin-draining-group").partitionsToOffsetAndMetadata()
            .get(20, TimeUnit.SECONDS).keySet().equals(Set.of(RETAINED)), 60000, "Offsets of the removed partition must be cleaned up");
        assertEquals(4L, admin.listOffsets(Map.of(RETAINED, OffsetSpec.latest())).partitionResult(RETAINED)
            .get(20, TimeUnit.SECONDS).offset());
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2)
    @Timeout(420)
    public void operatorCanAbortATransactionThatHoldsUpADrain(ClusterInstance cluster) throws Exception {
        String control = "admin-hanging-control";
        TopicPartition controlTail = new TopicPartition(control, 1);
        try (Admin admin = admin(cluster)) {
            admin.createTopics(List.of(
                new NewTopic(TOPIC, 3, (short) 2).configs(Map.of(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0")),
                new NewTopic(control, 2, (short) 2).configs(Map.of(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0"))))
                .all().get(20, TimeUnit.SECONDS);
            // The producer writes to the tail inside a transaction and then disappears without finishing it. Its
            // transaction timeout is long, so the coordinator will not clean up after it for a long time.
            Producer<String, String> crashed = stringProducer(cluster, Map.of(
                ProducerConfig.TRANSACTIONAL_ID_CONFIG, "admin-hanging-transaction",
                ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 600000));
            crashed.initTransactions();
            crashed.beginTransaction();
            crashed.send(new ProducerRecord<>(TOPIC, 2, "key", "abandoned")).get(20, TimeUnit.SECONDS);
            crashed.close(Duration.ZERO);

            admin.deletePartitions(Map.of(TOPIC, 2, control, 1)).all().get(20, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> admin.describeTopics(List.of(control)).allTopicNames().get(20, TimeUnit.SECONDS)
                .get(control).partitions().size() == 1, 90000, "Expected " + controlTail + " to be removed");
            assertTrue(describe(admin).partitions().get(2).isDraining(), "The abandoned transaction must hold up the removal");

            // The operator finds the transaction on the draining partition and aborts it there.
            ProducerState abandoned = admin.describeProducers(List.of(TAIL)).partitionResult(TAIL).get(20, TimeUnit.SECONDS)
                .activeProducers().stream().filter(producer -> producer.currentTransactionStartOffset().isPresent())
                .findFirst().orElseThrow();
            admin.abortTransaction(new AbortTransactionSpec(TAIL, abandoned.producerId(), (short) abandoned.producerEpoch(),
                abandoned.coordinatorEpoch().orElse(0))).all().get(20, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> describe(admin).partitions().size() == 2, 90000,
                "Aborting the abandoned transaction must let the partition be removed");
        }
    }

    private static Producer<String, String> stringProducer(ClusterInstance cluster, Map<String, Object> overrides) {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 300000);
        config.putAll(overrides);
        return cluster.producer(config);
    }

    private static TopicDescription describe(Admin admin) throws Exception {
        return admin.describeTopics(List.of(TOPIC)).allTopicNames().get(20, TimeUnit.SECONDS).get(TOPIC);
    }
}
