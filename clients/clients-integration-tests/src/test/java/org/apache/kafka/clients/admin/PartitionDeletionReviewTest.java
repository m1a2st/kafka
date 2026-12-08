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

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.clients.PartitionDeletionTestUtils.CHECK_INTERVAL_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.WAIT_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.beginningOffset;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.committedOffsets;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.consume;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.consumer;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.createTopic;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.decreaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.endOffset;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.increaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.leaderEpoch;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.partition;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.partitionCount;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.produce;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.producer;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.restartBroker;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForActive;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainState;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainingFrom;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForPartitionCount;
import static org.apache.kafka.common.PartitionDrainState.CONFIRMED;
import static org.apache.kafka.common.PartitionDrainState.WRITES_FENCED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Partition deletion as its users see it: producers, consumer groups of both protocols and transactions, on a
 * single broker.
 */
@ClusterTestDefaults(
    types = {Type.KRAFT},
    brokers = 1,
    serverProperties = {
        @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        @ClusterConfigProperty(key = "offsets.topic.replication.factor", value = "1"),
        @ClusterConfigProperty(key = "offsets.topic.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.replication.factor", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.min.isr", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "group.initial.rebalance.delay.ms", value = "0"),
        @ClusterConfigProperty(key = "partition.drain.check.interval.ms", value = CHECK_INTERVAL_MS)
    }
)
public class PartitionDeletionReviewTest {
    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(180)
    public void removalWaitsForTransactionWhileAnotherTopicCompletes(ClusterInstance cluster) throws Exception {
        String blocked = "review-transaction-blocked";
        String control = "review-transaction-control";
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = producer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "review-normal-transaction"))) {
            createTopic(admin, blocked, 2, 1, 0L, 0L);
            createTopic(admin, control, 2, 1, 0L, 0L);
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(blocked, 1, "key", "unresolved")).get(20, TimeUnit.SECONDS);

            admin.deletePartitions(Map.of(
                blocked, PartitionsToDelete.decreaseTo(1),
                control, PartitionsToDelete.decreaseTo(1))).all().get(20, TimeUnit.SECONDS);
            // Completion on the control topic proves that removal processing has actually run.
            waitForPartitionCount(admin, control, 1);
            TopicPartitionInfo tail = waitForDrainState(admin, blocked, 1, WRITES_FENCED, CONFIRMED);
            assertEquals(WRITES_FENCED, tail.drainState(), "An unresolved transaction must block the confirmation");
            assertEquals(2, partitionCount(admin, blocked));

            producer.abortTransaction();
            waitForPartitionCount(admin, blocked, 1);
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(blocked, 0, "key", "surviving-transaction")).get(20, TimeUnit.SECONDS);
            producer.commitTransaction();
            assertEquals(List.of("surviving-transaction"), consume(cluster, blocked, 0, 1));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(180)
    public void reopeningRetainsLogAndContinuesOffsets(ClusterInstance cluster) throws Exception {
        String topic = "review-reopen-log";
        try (Admin admin = cluster.admin(); Producer<String, String> producer = producer(cluster)) {
            createTopic(admin, topic, 2, 1, 0L, 60000L);
            assertEquals(0L, produce(producer, topic, 1, "before"));
            decreaseTo(admin, topic, 1);
            waitForDrainState(admin, topic, 1, CONFIRMED);

            increaseTo(admin, topic, 2);
            waitForActive(admin, topic, 2);
            TestUtils.waitForCondition(() -> producer.partitionsFor(topic).size() == 2, WAIT_MS,
                "The producer must see the reopened partition");
            assertEquals(1L, produce(producer, topic, 1, "after"));
            assertEquals(List.of("before", "after"), consume(cluster, topic, 1, 2));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(180)
    public void keyedAndUnkeyedProducersRouteOnlyToActivePartitions(ClusterInstance cluster) throws Exception {
        String topic = "review-producer-convergence";
        try (Admin admin = cluster.admin()) {
            createTopic(admin, topic, 4, 1, 0L, 60000L);
            decreaseTo(admin, topic, 2);
            waitForDrainingFrom(admin, topic, 2);
            try (Producer<String, String> producer = producer(cluster)) {
                for (int i = 0; i < 32; i++) {
                    assertTrue(producer.send(new ProducerRecord<>(topic, "key-" + i, "keyed-" + i))
                        .get(20, TimeUnit.SECONDS).partition() < 2);
                    assertTrue(producer.send(new ProducerRecord<String, String>(topic, "unkeyed-" + i))
                        .get(20, TimeUnit.SECONDS).partition() < 2);
                }
            }
            assertEquals(4, partitionCount(admin, topic),
                "Successful routing must not depend on physically deleting the draining replicas");
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(180)
    public void classicSubscriptionIncludesRetainedDrainingPartitions(ClusterInstance cluster) throws Exception {
        verifySubscriptionDuringDrain(cluster, "classic");
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(180)
    public void consumerProtocolSubscriptionIncludesRetainedDrainingPartitions(ClusterInstance cluster) throws Exception {
        verifySubscriptionDuringDrain(cluster, "consumer");
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(180)
    public void consumerProtocolGroupReconcilesAfterPhysicalRemoval(ClusterInstance cluster) throws Exception {
        String topic = "review-consumer-physical-removal";
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = producer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "review-consumer-removal-transaction"));
             Consumer<String, String> consumer = consumer(cluster, Map.of(
                 ConsumerConfig.GROUP_ID_CONFIG, "review-consumer-removal-group",
                 ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer"))) {
            createTopic(admin, topic, 4, 1, 0L, 0L);
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(topic, 3, "key", "hold-tail-until-assigned"))
                .get(20, TimeUnit.SECONDS);
            consumer.subscribe(List.of(topic));
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100));
                return consumer.assignment().size() == 4;
            }, WAIT_MS, "Consumer must own the original partition set before shrinking");

            decreaseTo(admin, topic, 2);
            waitForDrainState(admin, topic, 3, WRITES_FENCED);
            producer.abortTransaction();
            waitForPartitionCount(admin, topic, 2);

            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100));
                return consumer.assignment().equals(Set.of(
                    new TopicPartition(topic, 0), new TopicPartition(topic, 1)));
            }, WAIT_MS, "The consumer group must revoke physically removed tail partitions and keep consuming");
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(180)
    public void removedPartitionIdIsRecreatedEmptyAtItsFinalOffset(ClusterInstance cluster) throws Exception {
        String topic = "review-partition-id-recreation";
        // The same producer writes before the removal and after the recreation: its cached metadata for the
        // removed partition must be replaced rather than keep it pointed at a leader epoch that is gone.
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = producer(cluster)) {
            createTopic(admin, topic, 3, 1, 0L, 0L);
            assertEquals(1L, produce(producer, topic, 2, "removed-0", "removed-1"));
            int removedLeaderEpoch = leaderEpoch(admin, topic, 2);
            decreaseTo(admin, topic, 1);
            waitForPartitionCount(admin, topic, 1);

            // 3 -> 1 -> 3: the removed IDs are created again.
            increaseTo(admin, topic, 3);
            waitForActive(admin, topic, 3);
            TestUtils.waitForCondition(() -> endOffset(admin, topic, 2) == 2L, WAIT_MS,
                "The recreated partition must start at the offset at which the removed one ended");
            assertEquals(2L, beginningOffset(admin, topic, 2));
            assertEquals(0L, endOffset(admin, topic, 1), "A partition that never held a record starts at offset 0");
            assertTrue(leaderEpoch(admin, topic, 2) > removedLeaderEpoch,
                "A recreated partition must start above the leader epochs of the removed one");
            assertEquals(2L, produce(producer, topic, 2, "recreated"));
            assertEquals(List.of("recreated"), consume(cluster, topic, 2, 1));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(180)
    public void brokerRestartRestoresDrainAndReopeningKeepsData(ClusterInstance cluster) throws Exception {
        String topic = "review-drain-restart";
        try (Admin admin = cluster.admin()) {
            createTopic(admin, topic, 2, 1, 0L, 600000L);
            try (Producer<String, String> producer = producer(cluster)) {
                produce(producer, topic, 1, "before-restart");
            }
            decreaseTo(admin, topic, 1);
            TopicPartitionInfo before = waitForDrainState(admin, topic, 1, CONFIRMED);
            int brokerId = cluster.brokerIds().iterator().next();
            restartBroker(cluster, brokerId);
            // The restart changes the leader epoch, so the confirmation is void and the leader confirms again.
            TopicPartitionInfo after = waitForDrainState(admin, topic, 1, CONFIRMED);
            assertEquals(before.drainDeadlineMs(), after.drainDeadlineMs());
            assertEquals(before.drainWriteFenceMs(), after.drainWriteFenceMs());

            increaseTo(admin, topic, 2);
            waitForActive(admin, topic, 2);
            try (Producer<String, String> producer = producer(cluster)) {
                assertEquals(1L, produce(producer, topic, 1, "after-restart"));
            }
            assertEquals(List.of("before-restart", "after-restart"), consume(cluster, topic, 1, 2));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(180)
    public void classicGroupOffsetsAreCleanedAfterPhysicalRemoval(ClusterInstance cluster) throws Exception {
        verifyOffsetsAfterPhysicalRemoval(cluster, "classic");
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(180)
    public void consumerProtocolGroupOffsetsAreCleanedAfterPhysicalRemoval(ClusterInstance cluster) throws Exception {
        verifyOffsetsAfterPhysicalRemoval(cluster, "consumer");
    }

    /**
     * A group that is running when the tail is removed. It had read partition 3 to its end and was one record
     * behind in partition 2: the offset of partition 3 is kept, the offset of partition 2 is deleted.
     */
    private static void verifyOffsetsAfterPhysicalRemoval(ClusterInstance cluster, String protocol) throws Exception {
        String topic = "review-offset-removal-" + protocol;
        String groupId = "review-offset-removal-group-" + protocol;
        TopicPartition behind = new TopicPartition(topic, 2);
        TopicPartition atEnd = new TopicPartition(topic, 3);
        Set<TopicPartition> retained = Set.of(new TopicPartition(topic, 0), new TopicPartition(topic, 1));
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = producer(cluster);
             Consumer<String, String> consumer = consumer(cluster, Map.of(
                 ConsumerConfig.GROUP_ID_CONFIG, groupId, ConsumerConfig.GROUP_PROTOCOL_CONFIG, protocol))) {
            createTopic(admin, topic, 4, 1, 0L, 0L);
            for (int partition = 0; partition < 4; partition++) {
                produce(producer, topic, partition, "before-" + partition + "-a", "before-" + partition + "-b");
            }
            consumer.subscribe(List.of(topic));
            Set<String> beforeValues = new HashSet<>();
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100)).forEach(record -> beforeValues.add(record.value()));
                return beforeValues.size() == 8;
            }, WAIT_MS, "The active group must consume and own all four original partitions");
            consumer.commitSync();
            consumer.commitSync(Map.of(behind, new OffsetAndMetadata(1L)));
            Map<TopicPartition, OffsetAndMetadata> beforeOffsets = committedOffsets(admin, groupId);
            assertEquals(4, beforeOffsets.size());
            assertEquals(1L, beforeOffsets.get(behind).offset());
            assertEquals(2L, beforeOffsets.get(atEnd).offset());

            decreaseTo(admin, topic, 2);
            waitForPartitionCount(admin, topic, 2);
            Set<TopicPartition> expected = new HashSet<>(retained);
            expected.add(atEnd);
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100));
                return consumer.assignment().equals(retained) && committedOffsets(admin, groupId).keySet().equals(expected);
            }, WAIT_MS, () -> "Removal must delete the offset inside the removed data and keep the one at its end: " +
                committedOffsetsQuietly(admin, groupId));
            Map<TopicPartition, OffsetAndMetadata> retainedOffsets = committedOffsets(admin, groupId);
            retained.forEach(partition -> assertEquals(2L, retainedOffsets.get(partition).offset()));
            assertEquals(2L, retainedOffsets.get(atEnd).offset());

            for (int partition = 0; partition < 2; partition++) {
                produce(producer, topic, partition, "after-" + partition);
            }
            Set<String> afterValues = new HashSet<>();
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100)).forEach(record -> afterValues.add(record.value()));
                return afterValues.equals(Set.of("after-0", "after-1"));
            }, WAIT_MS, "The same group must continue reading both retained partitions after cleanup");
            consumer.commitSync();
            Map<TopicPartition, OffsetAndMetadata> afterOffsets = committedOffsets(admin, groupId);
            assertEquals(expected, afterOffsets.keySet());
            retained.forEach(partition -> assertEquals(3L, afterOffsets.get(partition).offset()));
        }
    }

    private static String committedOffsetsQuietly(Admin admin, String groupId) {
        try {
            return committedOffsets(admin, groupId).toString();
        } catch (Exception e) {
            return e.toString();
        }
    }

    private static void verifySubscriptionDuringDrain(ClusterInstance cluster, String protocol) throws Exception {
        String topic = "review-subscription-" + protocol;
        try (Admin admin = cluster.admin()) {
            createTopic(admin, topic, 2, 1, 0L, 600000L);
            try (Producer<String, String> producer = producer(cluster)) {
                produce(producer, topic, 1, "readable-during-drain");
            }
            decreaseTo(admin, topic, 1);
            waitForDrainState(admin, topic, 1, CONFIRMED);
            try (Consumer<String, String> consumer = consumer(cluster, Map.of(
                ConsumerConfig.GROUP_ID_CONFIG, "review-group-" + protocol,
                ConsumerConfig.GROUP_PROTOCOL_CONFIG, protocol))) {
                consumer.subscribe(List.of(topic));
                List<String> values = new ArrayList<>();
                TestUtils.waitForCondition(() -> {
                    consumer.poll(Duration.ofMillis(100)).forEach(record -> values.add(record.value()));
                    return !values.isEmpty();
                }, WAIT_MS, "A subscription started during draining must still consume retained tail data");
                assertEquals(List.of("readable-during-drain"), values);
                assertTrue(consumer.assignment().contains(new TopicPartition(topic, 1)));
                assertTrue(partition(admin, topic, 1).isDraining());
            }
        }
    }
}
