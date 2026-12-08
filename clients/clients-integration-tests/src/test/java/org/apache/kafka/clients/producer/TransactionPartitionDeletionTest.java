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
package org.apache.kafka.clients.producer;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.PartitionsToDelete;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterFeature;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.ClusterTests;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.image.LocalReplicaChanges.WriteState;
import org.apache.kafka.server.common.Feature;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Timeout;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.clients.PartitionDeletionTestUtils.CHECK_INTERVAL_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.SEAL_HOLD_TIMEOUT_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.WAIT_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.consume;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.createTopic;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.decreaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.endOffset;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.holdSealed;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.partition;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.partitionCount;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.produceToLeader;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.producer;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.restartBroker;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.topicImage;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainState;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainStates;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainWriteState;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForPartitionCount;
import static org.apache.kafka.common.PartitionDrainState.CONFIRMED;
import static org.apache.kafka.common.PartitionDrainState.NOT_DRAINING;
import static org.apache.kafka.common.PartitionDrainState.READY_FOR_REMOVAL;
import static org.apache.kafka.common.PartitionDrainState.SEALED;
import static org.apache.kafka.common.PartitionDrainState.WRITES_FENCED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Transactions and the steps of a drain: an open transaction holds up the confirmation, a fenced partition still
 * takes transaction markers, and a sealed partition acknowledges them without writing them.
 */
@ClusterTestDefaults(
    types = {Type.KRAFT},
    brokers = 2,
    serverProperties = {
        @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        @ClusterConfigProperty(key = "offsets.topic.replication.factor", value = "1"),
        @ClusterConfigProperty(key = "offsets.topic.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.replication.factor", value = "2"),
        @ClusterConfigProperty(key = "transaction.state.log.min.isr", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "partition.drain.check.interval.ms", value = CHECK_INTERVAL_MS)
    }
)
public class TransactionPartitionDeletionTest {
    private static final long LONG_MS = 3600000L;

    /**
     * A transactional producer that never refreshes its metadata on its own, so that it keeps addressing a
     * partition that has started to drain, and that gives up on a record quickly.
     */
    private static Producer<String, String> staleTransactionalProducer(ClusterInstance cluster, String transactionalId) {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
        config.put(ProducerConfig.METADATA_MAX_AGE_CONFIG, 3600000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 6000);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000);
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 30000);
        return producer(cluster, config);
    }

    /**
     * Commit one record to each of the given partitions, which also makes the producer cache their metadata.
     */
    private static void commitOneRecordTo(Producer<String, String> producer, String topic, int... partitions) throws Exception {
        producer.beginTransaction();
        for (int id : partitions) {
            producer.send(new ProducerRecord<>(topic, id, "key", "committed-" + id)).get(30, TimeUnit.SECONDS);
        }
        producer.commitTransaction();
    }

    /**
     * Start a transaction and address a record to a partition whose writes are rejected. The record fails, but
     * the partition is part of the transaction from then on, without holding any of its data.
     */
    private static void addPartitionWithoutData(Producer<String, String> producer, String topic, int partition) {
        producer.beginTransaction();
        ExecutionException e = assertThrows(ExecutionException.class,
            () -> producer.send(new ProducerRecord<>(topic, partition, "key", "refused")).get(60, TimeUnit.SECONDS));
        assertTrue(e.getCause() instanceof TimeoutException || e.getCause() instanceof NotLeaderOrFollowerException,
            "Unexpected failure for a partition whose writes are rejected: " + e.getCause());
    }

    @ClusterTests({
        @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, features = {
            @ClusterFeature(feature = Feature.TRANSACTION_VERSION, version = 1)}),
        @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, features = {
            @ClusterFeature(feature = Feature.TRANSACTION_VERSION, version = 2)})
    })
    @Timeout(300)
    public void openTransactionBlocksTheConfirmationUntilItsMarkerIsWritten(ClusterInstance cluster) throws Exception {
        String topic = "transaction-open-at-fence";
        TopicPartition tail = new TopicPartition(topic, 1);
        try (Admin admin = cluster.admin();
             Producer<String, String> transactional = staleTransactionalProducer(cluster, "transaction-open-at-fence-id")) {
            createTopic(admin, topic, Map.of(0, List.of(0), 1, List.of(0)), 0L, LONG_MS);
            transactional.initTransactions();
            commitOneRecordTo(transactional, topic, 0, 1);
            transactional.beginTransaction();
            transactional.send(new ProducerRecord<>(topic, 1, "key", "open")).get(30, TimeUnit.SECONDS);
            // One committed record, its marker, and the record of the open transaction.
            TestUtils.waitForCondition(() -> endOffset(admin, topic, 1) == 3L, WAIT_MS, "Unexpected end offset before the drain");

            decreaseTo(admin, topic, 1);
            // The request fences the writes. The leader does not confirm while the transaction is open, however
            // long that takes: the description shows the step at which the drain waits.
            waitForDrainState(admin, topic, 1, WRITES_FENCED);
            assertEquals(1, admin.describeProducers(List.of(tail)).partitionResult(tail).get(30, TimeUnit.SECONDS)
                .activeProducers().stream().filter(state -> state.currentTransactionStartOffset().isPresent()).count());
            assertEquals(Errors.NOT_LEADER_OR_FOLLOWER, produceToLeader(cluster, admin, topic, 1, "fenced"));
            assertEquals(WRITES_FENCED, partition(admin, topic, 1).drainState());

            // The commit marker is written to the fenced partition, after which the leader confirms.
            transactional.commitTransaction();
            waitForDrainState(admin, topic, 1, CONFIRMED);
            assertEquals(4L, endOffset(admin, topic, 1));
            assertEquals(List.of("committed-1", "open"), consume(cluster, topic, 1, 2));
            assertEquals(0, admin.describeProducers(List.of(tail)).partitionResult(tail).get(30, TimeUnit.SECONDS)
                .activeProducers().stream().filter(state -> state.currentTransactionStartOffset().isPresent()).count());
        }
    }

    @ClusterTests({
        @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, features = {
            @ClusterFeature(feature = Feature.TRANSACTION_VERSION, version = 1)}),
        @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, features = {
            @ClusterFeature(feature = Feature.TRANSACTION_VERSION, version = 2)})
    })
    @Timeout(300)
    public void markerOfTransactionWithoutDataIsWrittenToFencedPartition(ClusterInstance cluster) throws Exception {
        String topic = "transaction-marker-fenced";
        try (Admin admin = cluster.admin();
             Producer<String, String> transactional = staleTransactionalProducer(cluster, "transaction-marker-fenced-id")) {
            createTopic(admin, topic, Map.of(0, List.of(0), 1, List.of(0)), 0L, LONG_MS);
            transactional.initTransactions();
            commitOneRecordTo(transactional, topic, 0, 1);
            TestUtils.waitForCondition(() -> endOffset(admin, topic, 1) == 2L, WAIT_MS, "Unexpected end offset before the drain");
            decreaseTo(admin, topic, 1);
            waitForDrainState(admin, topic, 1, CONFIRMED);

            // The transaction includes the fenced partition without having written to it. Its marker is still
            // written there, so the log of a fenced partition can grow.
            addPartitionWithoutData(transactional, topic, 1);
            transactional.abortTransaction();
            TestUtils.waitForCondition(() -> endOffset(admin, topic, 1) == 3L, WAIT_MS,
                "The marker of the transaction must be written to the fenced partition");
            assertEquals(List.of("committed-1"), consume(cluster, topic, 1, 1));
            // A marker changes neither the leader nor the ISR, so the confirmation still applies.
            assertEquals(CONFIRMED, partition(admin, topic, 1).drainState());

            // The producer goes on with the partitions that are left.
            commitOneRecordTo(transactional, topic, 0);
            assertEquals(List.of("committed-0", "committed-0"), consume(cluster, topic, 0, 2));
        }
    }

    @ClusterTests({
        @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, features = {
            @ClusterFeature(feature = Feature.TRANSACTION_VERSION, version = 1)}),
        @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, features = {
            @ClusterFeature(feature = Feature.TRANSACTION_VERSION, version = 2)})
    })
    @Timeout(300)
    public void markerDuringTheSealIsAcknowledgedWithoutBeingWritten(ClusterInstance cluster) throws Exception {
        String topic = "transaction-marker-sealed";
        try (Admin admin = cluster.admin();
             Producer<String, String> transactional = staleTransactionalProducer(cluster, "transaction-marker-sealed-id")) {
            createTopic(admin, topic, Map.of(0, List.of(0), 1, List.of(1)), 0L, SEAL_HOLD_TIMEOUT_MS);
            transactional.initTransactions();
            commitOneRecordTo(transactional, topic, 0, 1);
            TestUtils.waitForCondition(() -> endOffset(admin, topic, 1) == 2L, WAIT_MS, "Unexpected end offset before the drain");
            decreaseTo(admin, topic, 1);
            assertEquals(1, holdSealed(cluster, admin, topic, 1));
            waitForDrainWriteState(cluster, 1, topic, 1, WriteState.SEALED);

            // The transaction includes the sealed partition without having written to it. The leader answers the
            // marker with success and does not write it, so the transaction ends and the log end stays final.
            addPartitionWithoutData(transactional, topic, 1);
            long start = System.currentTimeMillis();
            transactional.abortTransaction();
            commitOneRecordTo(transactional, topic, 0);
            assertTrue(System.currentTimeMillis() - start < 30000, "The transaction was held up by the sealed partition");
            assertEquals(2L, endOffset(admin, topic, 1));
            assertEquals(SEALED, partition(admin, topic, 1).drainState());
            assertEquals(List.of("committed-0", "committed-0"), consume(cluster, topic, 0, 2));

            // When the leader gets through to the controller again, the partition is removed at that offset.
            restartBroker(cluster, 1);
            waitForPartitionCount(admin, topic, 1);
            assertEquals(2L, topicImage(cluster, 0, topic).removedPartitions().get(1).finalOffset());
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void sealedPartitionBelowOneWithoutLeaderDoesNotHoldUpTransaction(ClusterInstance cluster) throws Exception {
        String topic = "transaction-sealed-blocked";
        try (Admin admin = cluster.admin();
             Producer<String, String> transactional = staleTransactionalProducer(cluster, "transaction-sealed-blocked-id")) {
            createTopic(admin, topic, Map.of(0, List.of(0), 1, List.of(0), 2, List.of(1)), 0L, SEAL_HOLD_TIMEOUT_MS);
            transactional.initTransactions();
            commitOneRecordTo(transactional, topic, 0, 1, 2);
            TestUtils.waitForCondition(() -> endOffset(admin, topic, 1) == 2L, WAIT_MS, "Unexpected end offset before the drain");
            decreaseTo(admin, topic, 1);
            // Partition 2 is sealed and its leader goes away before the controller learns its final offset.
            // Partition 1 has reported its final offset and cannot be removed before partition 2.
            assertEquals(1, holdSealed(cluster, admin, topic, 2));
            waitForDrainStates(admin, topic, NOT_DRAINING, READY_FOR_REMOVAL, SEALED);
            cluster.shutdownBroker(1);
            TestUtils.waitForCondition(() -> partition(admin, topic, 2).leader() == null, WAIT_MS,
                "Partition 2 must be left without a leader");

            // A transaction that includes partition 1 still ends, although the partition may stay sealed for long.
            addPartitionWithoutData(transactional, topic, 1);
            long start = System.currentTimeMillis();
            transactional.abortTransaction();
            commitOneRecordTo(transactional, topic, 0);
            assertTrue(System.currentTimeMillis() - start < 30000, "The transaction was held up by the sealed partition");
            assertEquals(2L, endOffset(admin, topic, 1));
            assertEquals(READY_FOR_REMOVAL, partition(admin, topic, 1).drainState());
            assertEquals(SEALED, partition(admin, topic, 2).drainState());
            assertNull(partition(admin, topic, 2).leader());
            assertEquals(3, partitionCount(admin, topic));

            // Both partitions are removed once partition 2 has a leader that reports.
            cluster.startBroker(1);
            waitForPartitionCount(admin, topic, 1);
            assertEquals(2L, topicImage(cluster, 0, topic).removedPartitions().get(1).finalOffset());
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void markerWaitsForMinInSyncReplicasAndRemovalWaitsForTheMarker(ClusterInstance cluster) throws Exception {
        String topic = "transaction-min-isr";
        String control = "transaction-min-isr-control";
        try (Admin admin = cluster.admin();
             Producer<String, String> transactional = staleTransactionalProducer(cluster, "transaction-min-isr-id")) {
            Map<String, String> configs = new HashMap<>();
            configs.put(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0");
            configs.put(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0");
            configs.put(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2");
            createTopic(admin, new NewTopic(topic, Map.of(0, List.of(0, 1), 1, List.of(0, 1))).configs(configs));
            transactional.initTransactions();
            transactional.beginTransaction();
            transactional.send(new ProducerRecord<>(topic, 1, "key", "open")).get(30, TimeUnit.SECONDS);

            // The follower stops, which leaves the tail with fewer in-sync replicas than a marker needs.
            int leader = partition(admin, topic, 1).leader().id();
            int follower = 1 - leader;
            cluster.shutdownBroker(follower);
            TestUtils.waitForCondition(() -> partition(admin, topic, 1).isr().size() == 1, WAIT_MS,
                "The stopped follower must leave the ISR");
            createTopic(admin, control, Map.of(0, List.of(leader), 1, List.of(leader)), 0L, 0L);

            admin.deletePartitions(Map.of(
                topic, PartitionsToDelete.decreaseTo(1),
                control, PartitionsToDelete.decreaseTo(1))).all().get(30, TimeUnit.SECONDS);
            waitForDrainState(admin, topic, 1, WRITES_FENCED);
            // The producer ends its transaction, but the marker cannot be written to the tail. The transaction
            // stays unresolved there, the leader does not confirm, and the partition is not removed, while a
            // partition of another topic is drained and removed meanwhile.
            transactional.commitTransaction();
            waitForPartitionCount(admin, control, 1);
            assertEquals(WRITES_FENCED, partition(admin, topic, 1).drainState());
            assertEquals(1L, endOffset(admin, topic, 1), "The marker must not be written below the minimum ISR");
            assertEquals(2, partitionCount(admin, topic));

            // When the follower is back in sync, the marker is written and the partition is removed with it.
            cluster.startBroker(follower);
            waitForPartitionCount(admin, topic, 1);
            assertEquals(2L, topicImage(cluster, leader, topic).removedPartitions().get(1).finalOffset());
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void transactionsOfSeveralProducersAllHaveToEndBeforeRemoval(ClusterInstance cluster) throws Exception {
        String topic = "transaction-several";
        try (Admin admin = cluster.admin();
             Producer<String, String> first = staleTransactionalProducer(cluster, "transaction-several-first");
             Producer<String, String> second = staleTransactionalProducer(cluster, "transaction-several-second")) {
            createTopic(admin, topic, Map.of(0, List.of(0), 1, List.of(0)), 0L, 0L);
            for (Producer<String, String> transactional : List.of(first, second)) {
                transactional.initTransactions();
                transactional.beginTransaction();
                transactional.send(new ProducerRecord<>(topic, 1, "key", "open")).get(30, TimeUnit.SECONDS);
            }
            admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(1))).all().get(30, TimeUnit.SECONDS);
            waitForDrainState(admin, topic, 1, WRITES_FENCED);

            // One of the two transactions ends. The other one still holds up the confirmation.
            first.commitTransaction();
            TestUtils.waitForCondition(() -> endOffset(admin, topic, 1) == 3L, WAIT_MS, "The commit marker was not written");
            assertEquals(List.of("open"), consume(cluster, topic, 1, 1));
            assertEquals(WRITES_FENCED, partition(admin, topic, 1).drainState());
            assertEquals(2, partitionCount(admin, topic));

            second.abortTransaction();
            waitForPartitionCount(admin, topic, 1);
            assertEquals(4L, topicImage(cluster, 0, topic).removedPartitions().get(1).finalOffset());
        }
    }
}
