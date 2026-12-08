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

import kafka.server.BrokerServer;
import kafka.server.ControllerServer;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.image.TopicImage;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.RemovedPartition;
import org.apache.kafka.raft.RaftLog;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.kafka.clients.PartitionDeletionTestUtils.CHECK_INTERVAL_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.WAIT_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.beginningOffset;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.consume;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.consumer;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.createTopic;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.decreaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.endOffset;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.increaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.leaderEpoch;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.produce;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.producer;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.restartBroker;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.shutdownActiveController;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.topicImage;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.values;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForActive;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForEndOffset;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForLogDirsGone;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForPartitionCount;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A partition ID that is removed and created again is the same partition, continuing after all of its earlier
 * data has been deleted: its offsets and its leader epochs go on from where the removed partition ended.
 */
@ClusterTestDefaults(
    types = {Type.KRAFT},
    brokers = 1,
    serverProperties = {
        @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        @ClusterConfigProperty(key = "offsets.topic.replication.factor", value = "1"),
        @ClusterConfigProperty(key = "offsets.topic.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "partition.drain.check.interval.ms", value = CHECK_INTERVAL_MS)
    }
)
public class PartitionRecreationTest {

    private static Map<Integer, RemovedPartition> waitForRemovedPartitions(ClusterInstance cluster, int brokerId, String topic,
                                                                         Set<Integer> expected) throws Exception {
        TestUtils.waitForCondition(() -> {
            TopicImage image = topicImage(cluster, brokerId, topic);
            return image != null && image.removedPartitions().keySet().equals(expected);
        }, WAIT_MS, () -> "Expected the removed partitions " + expected + " of " + topic + " but found " +
            Optional.ofNullable(topicImage(cluster, brokerId, topic)).map(TopicImage::removedPartitions));
        return topicImage(cluster, brokerId, topic).removedPartitions();
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void testShrinkGrowShrinkContinuesOffsetsOfEveryPartitionId(ClusterInstance cluster) throws Exception {
        String topic = "recreation-shrink-grow-shrink";
        int brokerId = cluster.brokerIds().iterator().next();
        try (Admin admin = cluster.admin(); Producer<String, String> writer = producer(cluster)) {
            createTopic(admin, topic, 5, 1, 0L, 0L);
            // Every partition ends at a different offset. Partition 4 never holds a record.
            produce(writer, topic, List.of(0), "first", 2);
            produce(writer, topic, List.of(1), "first", 1);
            produce(writer, topic, List.of(2), "first", 3);
            produce(writer, topic, List.of(3), "first", 5);
            Map<Integer, Long> finalOffsets = Map.of(2, 3L, 3, 5L, 4, 0L);
            Map<Integer, Integer> finalLeaderEpochs = new HashMap<>();
            for (int id = 2; id < 5; id++) {
                finalLeaderEpochs.put(id, leaderEpoch(admin, topic, id));
            }

            // 5 -> 2: the topic remembers where each removed partition ended.
            decreaseTo(admin, topic, 2);
            waitForPartitionCount(admin, topic, 2);
            Map<Integer, RemovedPartition> removed = waitForRemovedPartitions(cluster, brokerId, topic, Set.of(2, 3, 4));
            for (int id = 2; id < 5; id++) {
                assertEquals(finalOffsets.get(id), removed.get(id).finalOffset(), "Final offset of partition " + id);
                assertEquals(finalLeaderEpochs.get(id), removed.get(id).finalLeaderEpoch(), "Final leader epoch of partition " + id);
                waitForLogDirsGone(cluster, topic, id);
            }

            // 2 -> 5: each ID comes back empty, at the offset at which it ended and above its old leader epochs.
            increaseTo(admin, topic, 5);
            waitForActive(admin, topic, 5);
            waitForRemovedPartitions(cluster, brokerId, topic, Set.of());
            for (int id = 2; id < 5; id++) {
                long finalOffset = finalOffsets.get(id);
                waitForEndOffset(admin, topic, id, finalOffset);
                assertEquals(finalOffset, beginningOffset(admin, topic, id), "Log start offset of partition " + id);
                PartitionRegistration registration = topicImage(cluster, brokerId, topic).partitions().get(id);
                assertEquals(finalOffset, registration.startOffset);
                assertEquals(finalLeaderEpochs.get(id) + 1, registration.startLeaderEpoch);
                assertTrue(leaderEpoch(admin, topic, id) > finalLeaderEpochs.get(id));
                // The first new record gets the offset that follows the removed data.
                assertEquals(finalOffset, produce(writer, topic, id, "second-" + id + "-0"));
                assertEquals(List.of("second-" + id + "-0"), consume(cluster, topic, id, 1));
            }
            // The partitions that were kept are the ones that were always there.
            for (int kept = 0; kept < 2; kept++) {
                PartitionRegistration registration = topicImage(cluster, brokerId, topic).partitions().get(kept);
                assertEquals(0L, registration.startOffset);
                assertEquals(0, registration.startLeaderEpoch);
            }
            assertEquals(values("first", 0, 2), consume(cluster, topic, 0, 2));
            assertEquals(values("first", 1, 1), consume(cluster, topic, 1, 1));

            // 5 -> 3: partition 2, itself a recreation, is kept with its record. Partitions 3 and 4 end again.
            produce(writer, topic, 3, "second-3-1", "second-3-2");
            for (int id = 3; id < 5; id++) {
                finalLeaderEpochs.put(id, leaderEpoch(admin, topic, id));
            }
            decreaseTo(admin, topic, 3);
            waitForPartitionCount(admin, topic, 3);
            removed = waitForRemovedPartitions(cluster, brokerId, topic, Set.of(3, 4));
            assertEquals(8L, removed.get(3).finalOffset());
            assertEquals(1L, removed.get(4).finalOffset());
            assertEquals(finalLeaderEpochs.get(3), removed.get(3).finalLeaderEpoch());
            assertEquals(List.of("second-2-0"), consume(cluster, topic, 2, 1));
            assertEquals(3L, beginningOffset(admin, topic, 2));
            assertEquals(4L, endOffset(admin, topic, 2));

            // 3 -> 5 again.
            increaseTo(admin, topic, 5);
            waitForActive(admin, topic, 5);
            waitForEndOffset(admin, topic, 3, 8L);
            waitForEndOffset(admin, topic, 4, 1L);
            assertEquals(8L, beginningOffset(admin, topic, 3));
            assertEquals(1L, beginningOffset(admin, topic, 4));
            assertEquals(8L, produce(writer, topic, 3, "third"));
            assertEquals(1L, produce(writer, topic, 4, "third"));
            assertTrue(leaderEpoch(admin, topic, 3) > finalLeaderEpochs.get(3));
            assertEquals(List.of("third"), consume(cluster, topic, 3, 1));
        }
    }

    /**
     * Manually assigned consumers of every kind, each with its own reset policy.
     */
    private static Map<String, Consumer<String, String>> manualConsumers(ClusterInstance cluster, TopicPartition partition,
                                                                         Map<String, Object> overrides) {
        Map<String, Consumer<String, String>> consumers = new LinkedHashMap<>();
        for (String protocol : List.of("classic", "consumer")) {
            for (String reset : List.of("earliest", "latest", "none")) {
                Map<String, Object> config = new HashMap<>(overrides);
                config.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, protocol);
                config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, reset);
                config.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, 1000);
                Consumer<String, String> consumer = consumer(cluster, config);
                consumer.assign(List.of(partition));
                consumer.seekToBeginning(List.of(partition));
                consumers.put(protocol + "-" + reset, consumer);
            }
        }
        return consumers;
    }

    private static void closeAll(Map<String, Consumer<String, String>> consumers) {
        consumers.values().forEach(consumer -> consumer.close(Duration.ofSeconds(5)));
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void testConsumerAtTheFinalOffsetContinuesWithoutGapOrDuplicate(ClusterInstance cluster) throws Exception {
        String topic = "recreation-consumer-at-end";
        TopicPartition tail = new TopicPartition(topic, 1);
        Map<String, Consumer<String, String>> consumers = new LinkedHashMap<>();
        try (Admin admin = cluster.admin(); Producer<String, String> writer = producer(cluster)) {
            createTopic(admin, topic, 2, 1, 0L, 0L);
            produce(writer, topic, List.of(1), "old", 4);
            consumers.putAll(manualConsumers(cluster, tail, Map.of()));
            for (Map.Entry<String, Consumer<String, String>> entry : consumers.entrySet()) {
                List<String> read = new ArrayList<>();
                TestUtils.waitForCondition(() -> {
                    entry.getValue().poll(Duration.ofMillis(100)).forEach(record -> read.add(record.value()));
                    return read.size() == 4;
                }, WAIT_MS, () -> entry.getKey() + " read " + read);
                assertEquals(4L, entry.getValue().position(tail), entry.getKey());
            }

            decreaseTo(admin, topic, 1);
            waitForPartitionCount(admin, topic, 1);
            // The consumers still name the removed partition. Polling gives them nothing and no error, and they
            // can see for themselves that the partition is gone.
            for (Map.Entry<String, Consumer<String, String>> entry : consumers.entrySet()) {
                List<String> unexpected = new ArrayList<>();
                TestUtils.waitForCondition(() -> {
                    entry.getValue().poll(Duration.ofMillis(100)).forEach(record -> unexpected.add(record.value()));
                    return entry.getValue().partitionsFor(topic).size() == 1;
                }, WAIT_MS, entry.getKey() + " must see that the partition is gone");
                assertEquals(List.of(), unexpected, entry.getKey());
                assertEquals(Set.of(tail), entry.getValue().assignment(), entry.getKey());
            }

            increaseTo(admin, topic, 2);
            waitForActive(admin, topic, 2);
            assertEquals(6L, produce(writer, topic, 1, "new-0", "new-1", "new-2"));
            // Each of them is positioned at the offset at which the partition ended, which is where it starts
            // again. They go on with the first new record, whatever their reset policy is.
            for (Map.Entry<String, Consumer<String, String>> entry : consumers.entrySet()) {
                List<String> read = new ArrayList<>();
                List<Long> offsets = new ArrayList<>();
                TestUtils.waitForCondition(() -> {
                    entry.getValue().poll(Duration.ofMillis(100)).forEach(record -> {
                        read.add(record.value());
                        offsets.add(record.offset());
                    });
                    return read.size() >= 3;
                }, WAIT_MS, () -> entry.getKey() + " read " + read + " from the recreated partition");
                assertEquals(List.of("new-0", "new-1", "new-2"), read, entry.getKey());
                assertEquals(List.of(4L, 5L, 6L), offsets, entry.getKey());
            }
        } finally {
            closeAll(consumers);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void testConsumerBehindTheFinalOffsetFollowsItsResetPolicy(ClusterInstance cluster) throws Exception {
        String topic = "recreation-consumer-behind";
        TopicPartition tail = new TopicPartition(topic, 1);
        Map<String, Consumer<String, String>> consumers = new LinkedHashMap<>();
        try (Admin admin = cluster.admin(); Producer<String, String> writer = producer(cluster)) {
            createTopic(admin, topic, 2, 1, 0L, 0L);
            produce(writer, topic, List.of(1), "old", 4);
            int removedLeaderEpoch = leaderEpoch(admin, topic, 1);
            // Each consumer reads the partition and then goes back to its second record, as an application does
            // that has only finished processing the first one. Going back also discards what the consumer has
            // already fetched, which it would otherwise still hand out after the removal.
            consumers.putAll(manualConsumers(cluster, tail, Map.of()));
            for (Map.Entry<String, Consumer<String, String>> entry : consumers.entrySet()) {
                List<String> read = new ArrayList<>();
                TestUtils.waitForCondition(() -> {
                    entry.getValue().poll(Duration.ofMillis(100)).forEach(record -> read.add(record.value()));
                    return read.size() == 4;
                }, WAIT_MS, () -> entry.getKey() + " read " + read);
                entry.getValue().seek(tail, new OffsetAndMetadata(1L, Optional.of(removedLeaderEpoch), ""));
                assertEquals(1L, entry.getValue().position(tail), entry.getKey());
            }

            decreaseTo(admin, topic, 1);
            waitForPartitionCount(admin, topic, 1);
            increaseTo(admin, topic, 2);
            waitForActive(admin, topic, 2);
            assertEquals(6L, produce(writer, topic, 1, "new-0", "new-1", "new-2"));

            // Their position is below the start of the recreated partition. That is the position of a consumer
            // that fell behind retention, and it is handled in the same way.
            for (Map.Entry<String, Consumer<String, String>> entry : consumers.entrySet()) {
                String name = entry.getKey();
                Consumer<String, String> consumer = entry.getValue();
                List<String> unexpected = new ArrayList<>();
                if (name.endsWith("-none")) {
                    OffsetOutOfRangeException[] outOfRange = new OffsetOutOfRangeException[1];
                    TestUtils.waitForCondition(() -> {
                        try {
                            consumer.poll(Duration.ofMillis(100)).forEach(record -> unexpected.add(record.value()));
                            return false;
                        } catch (OffsetOutOfRangeException e) {
                            outOfRange[0] = e;
                            return true;
                        }
                    }, WAIT_MS, name + " must be told that its position is out of range");
                    assertEquals(List.of(), unexpected, name + " must not be given records");
                    assertEquals(Map.of(tail, 1L), outOfRange[0].offsetOutOfRangePartitions(), name);
                } else if (name.endsWith("-earliest")) {
                    List<Long> offsets = new ArrayList<>();
                    TestUtils.waitForCondition(() -> {
                        consumer.poll(Duration.ofMillis(100)).forEach(record -> offsets.add(record.offset()));
                        return offsets.size() >= 3;
                    }, WAIT_MS, () -> name + " read the offsets " + offsets);
                    assertEquals(List.of(4L, 5L, 6L), offsets, name);
                } else {
                    TestUtils.waitForCondition(() -> {
                        consumer.poll(Duration.ofMillis(100)).forEach(record -> unexpected.add(record.value()));
                        return consumer.position(tail) == 7L;
                    }, WAIT_MS, name + " must be reset to the end of the recreated partition");
                    assertEquals(List.of(), unexpected, name + " must start at the end");
                }
            }
        } finally {
            closeAll(consumers);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void testPositionsWithAndWithoutLeaderEpochAfterRecreation(ClusterInstance cluster) throws Exception {
        String topic = "recreation-seek";
        TopicPartition tail = new TopicPartition(topic, 1);
        try (Admin admin = cluster.admin(); Producer<String, String> writer = producer(cluster)) {
            createTopic(admin, topic, 2, 1, 0L, 0L);
            produce(writer, topic, List.of(1), "old", 4);
            int removedLeaderEpoch = leaderEpoch(admin, topic, 1);
            decreaseTo(admin, topic, 1);
            waitForPartitionCount(admin, topic, 1);
            increaseTo(admin, topic, 2);
            waitForActive(admin, topic, 2);
            assertEquals(6L, produce(writer, topic, 1, "new-0", "new-1", "new-2"));

            // Positions as an application would restore them from its own store after the recreation: the
            // offset alone, or the offset with the leader epoch of the record before it.
            Map<String, OffsetAndMetadata> atTheEnd = Map.of(
                "the final offset", new OffsetAndMetadata(4L),
                "the final offset and its leader epoch", new OffsetAndMetadata(4L, Optional.of(removedLeaderEpoch), ""));
            for (Map.Entry<String, OffsetAndMetadata> position : atTheEnd.entrySet()) {
                try (Consumer<String, String> consumer = consumer(cluster, Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none"))) {
                    consumer.assign(List.of(tail));
                    consumer.seek(tail, position.getValue());
                    List<Long> offsets = new ArrayList<>();
                    TestUtils.waitForCondition(() -> {
                        consumer.poll(Duration.ofMillis(100)).forEach(record -> offsets.add(record.offset()));
                        return offsets.size() >= 3;
                    }, WAIT_MS, () -> "A consumer at " + position.getKey() + " read the offsets " + offsets);
                    assertEquals(List.of(4L, 5L, 6L), offsets, position.getKey());
                }
            }
            Map<String, OffsetAndMetadata> inTheRemovedData = Map.of(
                "an offset of the removed data", new OffsetAndMetadata(1L),
                "an offset of the removed data and its leader epoch", new OffsetAndMetadata(1L, Optional.of(removedLeaderEpoch), ""),
                "offset 0", new OffsetAndMetadata(0L));
            for (Map.Entry<String, OffsetAndMetadata> position : inTheRemovedData.entrySet()) {
                try (Consumer<String, String> consumer = consumer(cluster, Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none"))) {
                    consumer.assign(List.of(tail));
                    consumer.seek(tail, position.getValue());
                    OffsetOutOfRangeException e = assertThrows(OffsetOutOfRangeException.class, () -> {
                        long deadline = System.currentTimeMillis() + WAIT_MS;
                        while (System.currentTimeMillis() < deadline) {
                            assertEquals(0, consumer.poll(Duration.ofMillis(100)).count(), position.getKey());
                        }
                    }, "A consumer at " + position.getKey() + " must be out of range");
                    assertEquals(Map.of(tail, position.getValue().offset()), e.offsetOutOfRangePartitions(), position.getKey());
                }
            }
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, controllers = 3, serverProperties = {
        @ClusterConfigProperty(key = "metadata.log.max.snapshot.interval.ms", value = "1000")
    })
    @Timeout(300)
    public void testFinalOffsetsSurviveSnapshotsBrokerRestartAndControllerFailover(ClusterInstance cluster) throws Exception {
        String topic = "recreation-snapshot";
        int brokerId = cluster.brokerIds().iterator().next();
        try (Admin admin = cluster.admin(); Producer<String, String> writer = producer(cluster)) {
            createTopic(admin, topic, 3, 1, 0L, 0L);
            produce(writer, topic, List.of(1), "old", 3);
            produce(writer, topic, List.of(2), "old", 6);
            decreaseTo(admin, topic, 1);
            waitForPartitionCount(admin, topic, 1);
            Map<Integer, RemovedPartition> removed = waitForRemovedPartitions(cluster, brokerId, topic, Set.of(1, 2));

            // Every node writes a snapshot that covers the removal.
            long removalOffset = ((BrokerServer) cluster.brokers().get(brokerId)).sharedServer().loader().lastAppliedOffset();
            List<RaftLog> logs = new ArrayList<>();
            logs.add(((BrokerServer) cluster.brokers().get(brokerId)).raftManager().raftLog());
            for (ControllerServer controller : cluster.controllers().values()) {
                logs.add(controller.raftManager().raftLog());
            }
            for (RaftLog log : logs) {
                TestUtils.waitForCondition(() -> log.latestSnapshotId().map(id -> id.offset() > removalOffset).orElse(false),
                    WAIT_MS, "No snapshot was written after the removal");
            }

            // The broker starts again from its snapshot, and another controller takes over.
            restartBroker(cluster, brokerId);
            shutdownActiveController(cluster);
            assertEquals(removed, waitForRemovedPartitions(cluster, brokerId, topic, Set.of(1, 2)));

            increaseTo(admin, topic, 3);
            waitForActive(admin, topic, 3);
            waitForEndOffset(admin, topic, 1, 3L);
            waitForEndOffset(admin, topic, 2, 6L);
            assertEquals(3L, beginningOffset(admin, topic, 1));
            assertEquals(6L, beginningOffset(admin, topic, 2));
            try (Producer<String, String> late = producer(cluster)) {
                assertEquals(6L, produce(late, topic, 2, "new"));
            }
            assertEquals(List.of("new"), consume(cluster, topic, 2, 1));
            assertTrue(leaderEpoch(admin, topic, 2) > removed.get(2).finalLeaderEpoch());
        }
    }
}
