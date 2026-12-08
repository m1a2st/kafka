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
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.UnsupportedVersionException;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.clients.PartitionDeletionTestUtils.CHECK_INTERVAL_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.WAIT_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.assertFails;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.beginningOffset;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.committedOffsets;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.consume;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.consumer;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.createTopic;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.decreaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.describe;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.endOffset;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.increaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.leaderEpoch;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.partition;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.partitionCount;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.produce;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.producer;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.shutdownActiveController;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForActive;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainState;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForLogDirsGone;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForPartitionCount;
import static org.apache.kafka.common.PartitionDrainState.CONFIRMED;
import static org.apache.kafka.common.PartitionDrainState.NOT_DRAINING;
import static org.apache.kafka.common.PartitionDrainState.WRITES_FENCED;
import static org.apache.kafka.common.PartitionDrainState.WRITE_GRACE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Partition deletion scenarios that need a running cluster: failures of the controller, of the partition leader
 * and of a follower in the middle of a deletion, and repeated deletion and recreation of the same partition IDs.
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
public class PartitionDeletionScenarioTest {
    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void repeatedShrinkAndRecreateContinuesOffsetsAndLeaderEpochs(ClusterInstance cluster) throws Exception {
        String topic = "scenario-repeated-recreation";
        try (Admin admin = cluster.admin(); Producer<String, String> producer = producer(cluster)) {
            createTopic(admin, topic, 3, 1, 0L, 0L);
            int previousLeaderEpoch = -1;
            for (int cycle = 0; cycle < 3; cycle++) {
                // Each time partition 2 comes back, it is empty and starts where it ended before, above the
                // leader epochs it had before.
                long startOffset = 2L * cycle;
                TestUtils.waitForCondition(() -> endOffset(admin, topic, 2) == startOffset, WAIT_MS,
                    "Partition 2 must start at offset " + startOffset);
                assertEquals(startOffset, beginningOffset(admin, topic, 2));
                assertEquals(startOffset + 1, produce(producer, topic, 2, "cycle-" + cycle + "-a", "cycle-" + cycle + "-b"));
                int leaderEpoch = leaderEpoch(admin, topic, 2);
                assertTrue(leaderEpoch > previousLeaderEpoch,
                    "Cycle " + cycle + " started at leader epoch " + leaderEpoch + " after " + previousLeaderEpoch);
                previousLeaderEpoch = leaderEpoch;
                assertEquals(List.of("cycle-" + cycle + "-a", "cycle-" + cycle + "-b"), consume(cluster, topic, 2, 2));
                // The partition that is never removed keeps accumulating.
                assertEquals((long) cycle, produce(producer, topic, 0, "retained-" + cycle));
                if (cycle < 2) {
                    // From the second cycle on, the leader confirms a partition that is itself a recreation.
                    decreaseTo(admin, topic, 2);
                    waitForPartitionCount(admin, topic, 2);
                    waitForLogDirsGone(cluster, topic, 2);
                    increaseTo(admin, topic, 3);
                    waitForActive(admin, topic, 3);
                }
            }
            assertEquals(List.of("retained-0", "retained-1", "retained-2"), consume(cluster, topic, 0, 3));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, controllers = 3)
    @Timeout(300)
    public void controllerFailoverDuringDrainNeitherLosesNorShortcutsTheRemoval(ClusterInstance cluster) throws Exception {
        String ready = "scenario-failover-ready";
        String blocked = "scenario-failover-blocked";
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = producer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "scenario-failover-transaction"))) {
            createTopic(admin, ready, 2, 1, 0L, 0L);
            createTopic(admin, blocked, 2, 1, 0L, 0L);
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(blocked, 1, "key", "unresolved")).get(20, TimeUnit.SECONDS);

            admin.deletePartitions(Map.of(
                ready, PartitionsToDelete.decreaseTo(1),
                blocked, PartitionsToDelete.decreaseTo(1))).all().get(20, TimeUnit.SECONDS);
            waitForDrainState(admin, blocked, 1, WRITES_FENCED);
            shutdownActiveController(cluster);

            // The controller that takes over removes the partition that is safe, whether its confirmation was
            // written before the failover or is sent again afterwards.
            waitForPartitionCount(admin, ready, 1);
            TopicPartitionInfo tail = waitForDrainState(admin, blocked, 1, WRITES_FENCED, CONFIRMED);
            assertEquals(WRITES_FENCED, tail.drainState(),
                "A new controller must not remove a partition whose transaction is unresolved");
            assertEquals(2, partitionCount(admin, blocked));

            producer.commitTransaction();
            waitForPartitionCount(admin, blocked, 1);

            // The cluster keeps working under the new controller. The record of the transaction and its marker
            // were removed with the partition, which continues after them.
            increaseTo(admin, blocked, 2);
            waitForActive(admin, blocked, 2);
            producer.beginTransaction();
            assertEquals(2L, producer.send(new ProducerRecord<>(blocked, 1, "key", "after-failover"))
                .get(20, TimeUnit.SECONDS).offset());
            producer.commitTransaction();
            assertEquals(List.of("after-failover"), consume(cluster, blocked, 1, 1));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, brokers = 3)
    @Timeout(300)
    public void leaderFailureDuringDrainIsConfirmedByTheNewLeader(ClusterInstance cluster) throws Exception {
        String topic = "scenario-leader-failure";
        try (Admin admin = cluster.admin()) {
            createTopic(admin, topic, 2, 3, 0L, 15000L);
            try (Producer<String, String> producer = producer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
                produce(producer, topic, List.of(1), "tail", 5);
            }
            decreaseTo(admin, topic, 1);
            waitForDrainState(admin, topic, 1, CONFIRMED);

            // The leader fails within the drain interval, so the partition is still there when it does.
            int failedLeader = partition(admin, topic, 1).leader().id();
            cluster.shutdownBroker(failedLeader);
            TestUtils.waitForCondition(() -> {
                List<TopicPartitionInfo> partitions = describe(admin, topic).partitions();
                if (partitions.size() < 2) {
                    return true;
                }
                Node leader = partitions.get(1).leader();
                return leader != null && leader.id() != failedLeader;
            }, WAIT_MS, "Another replica must take over the draining partition");

            waitForPartitionCount(admin, topic, 1);
            waitForLogDirsGone(cluster, topic, 1, failedLeader);

            // The failed broker missed the removal. When it returns, it discards its replica of the removed partition
            // and rejoins the partition that was kept.
            cluster.startBroker(failedLeader);
            waitForLogDirsGone(cluster, topic, 1);
            TestUtils.waitForCondition(() -> partition(admin, topic, 0).isr().size() == 3,
                WAIT_MS, "The restarted broker must rejoin the retained partition");
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, brokers = 2)
    @Timeout(300)
    public void replicaThatMissedRemovalAndRecreationStartsEmptyAtTheStartOffset(ClusterInstance cluster) throws Exception {
        String topic = "scenario-missed-recreation";
        try (Admin admin = cluster.admin()) {
            createTopic(admin, topic, 2, 2, 0L, 0L);
            try (Producer<String, String> producer = producer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
                produce(producer, topic, List.of(1), "old", 5);
            }
            int alive = partition(admin, topic, 1).leader().id();
            int offline = cluster.brokerIds().stream().filter(id -> id != alive).findFirst().orElseThrow();
            // Both replicas hold the five old records when one of them goes away.
            TestUtils.waitForCondition(() -> partition(admin, topic, 1).isr().size() == 2,
                WAIT_MS, "Both replicas must be in sync before one is stopped");
            cluster.shutdownBroker(offline);
            TestUtils.waitForCondition(() -> partition(admin, topic, 1).isr().size() == 1,
                WAIT_MS, "The stopped replica must leave the ISR");

            // While it is away, the partition is removed and its ID is created again with new records.
            decreaseTo(admin, topic, 1);
            waitForPartitionCount(admin, topic, 1);
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(2, List.of(List.of(alive, offline)))))
                .all().get(20, TimeUnit.SECONDS);
            waitForActive(admin, topic, 2);
            try (Producer<String, String> producer = producer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
                assertEquals(7L, produce(producer, topic, 1, "new-0", "new-1", "new-2"));
            }

            // The returning broker still has the removed data on disk, under the same topic ID and partition ID.
            cluster.startBroker(offline);
            TestUtils.waitForCondition(() -> partition(admin, topic, 1).isr().size() == 2,
                WAIT_MS, "The restarted broker must catch up on the recreated partition");

            // Make it the only source of the partition's data: it must serve the new records and nothing else.
            cluster.shutdownBroker(alive);
            TestUtils.waitForCondition(() -> {
                Node leader = partition(admin, topic, 1).leader();
                return leader != null && leader.id() == offline;
            }, WAIT_MS, "The restarted broker must take over the recreated partition");
            assertEquals(8L, endOffset(admin, topic, 1));
            assertEquals(5L, beginningOffset(admin, topic, 1));
            assertEquals(List.of("new-0", "new-1", "new-2"), consume(cluster, topic, 1, 3));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void committedTransactionReleasesTheDrain(ClusterInstance cluster) throws Exception {
        String blocked = "scenario-commit-blocked";
        String control = "scenario-commit-control";
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = producer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "scenario-commit-transaction"))) {
            createTopic(admin, blocked, 2, 1, 0L, 0L);
            createTopic(admin, control, 2, 1, 0L, 0L);
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(blocked, 0, "key", "kept")).get(20, TimeUnit.SECONDS);
            producer.send(new ProducerRecord<>(blocked, 1, "key", "in-the-tail")).get(20, TimeUnit.SECONDS);

            admin.deletePartitions(Map.of(
                blocked, PartitionsToDelete.decreaseTo(1),
                control, PartitionsToDelete.decreaseTo(1))).all().get(20, TimeUnit.SECONDS);
            waitForPartitionCount(admin, control, 1);
            assertEquals(WRITES_FENCED, waitForDrainState(admin, blocked, 1, WRITES_FENCED, CONFIRMED).drainState());

            // The commit marker is the one write that a fenced partition still accepts.
            producer.commitTransaction();
            waitForPartitionCount(admin, blocked, 1);
            assertEquals(List.of("kept"), consume(cluster, blocked, 0, 1));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void offsetsCommittedDuringADrainSurviveReopening(ClusterInstance cluster) throws Exception {
        String topic = "scenario-commit-during-drain";
        String groupId = "scenario-commit-during-drain-group";
        TopicPartition tail = new TopicPartition(topic, 1);
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = producer(cluster);
             Consumer<String, String> consumer = consumer(cluster, Map.of(ConsumerConfig.GROUP_ID_CONFIG, groupId))) {
            createTopic(admin, topic, 2, 1, 0L, 600000L);
            produce(producer, topic, 1, "before-0", "before-1", "before-2");
            decreaseTo(admin, topic, 1);
            waitForDrainState(admin, topic, 1, CONFIRMED);

            // A group can finish reading a draining partition and record how far it got.
            consumer.subscribe(List.of(topic));
            List<String> values = new ArrayList<>();
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100)).forEach(record -> values.add(record.value()));
                return values.size() == 3;
            }, WAIT_MS, "The group must read the records left in the draining partition");
            consumer.commitSync();
            assertEquals(3L, committedOffsets(admin, groupId).get(tail).offset());

            // Reopening keeps the partition, so the group carries on from its committed position.
            increaseTo(admin, topic, 2);
            waitForActive(admin, topic, 2);
            TestUtils.waitForCondition(() -> producer.partitionsFor(topic).size() == 2, WAIT_MS,
                "The producer must see the reopened partition");
            assertEquals(3L, produce(producer, topic, 1, "after"));
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100)).forEach(record -> values.add(record.value()));
                return values.size() == 4;
            }, WAIT_MS, "The group must continue reading the reopened partition");
            assertEquals(List.of("before-0", "before-1", "before-2", "after"), values);
            assertEquals(3L, committedOffsets(admin, groupId).get(tail).offset());
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void classicGroupThatReadToTheEndResumesWithTheFirstNewRecord(ClusterInstance cluster) throws Exception {
        verifyGroupResumesAfterRecreation(cluster, "classic", true);
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void consumerGroupThatReadToTheEndResumesWithTheFirstNewRecord(ClusterInstance cluster) throws Exception {
        verifyGroupResumesAfterRecreation(cluster, "consumer", true);
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void classicGroupThatWasBehindFollowsItsResetPolicy(ClusterInstance cluster) throws Exception {
        verifyGroupResumesAfterRecreation(cluster, "classic", false);
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void consumerGroupThatWasBehindFollowsItsResetPolicy(ClusterInstance cluster) throws Exception {
        verifyGroupResumesAfterRecreation(cluster, "consumer", false);
    }

    /**
     * Two groups stop before the partition is removed, one with {@code auto.offset.reset=earliest} and one with
     * {@code latest}, and return after its ID has been created again and written to.
     * <p>
     * If they had read the partition to its end, their committed offset is the final offset of the partition. It
     * is kept, and both resume with the first new record whatever their reset policy is. If they were behind,
     * their committed offset referred to deleted data and is gone, and each follows its reset policy.
     */
    private static void verifyGroupResumesAfterRecreation(ClusterInstance cluster, String protocol, boolean readToTheEnd)
        throws Exception {
        String topic = "scenario-offsets-" + protocol + (readToTheEnd ? "-end" : "-behind");
        TopicPartition tail = new TopicPartition(topic, 1);
        List<String> resets = List.of("earliest", "latest");
        long committed = readToTheEnd ? 2L : 1L;
        try (Admin admin = cluster.admin(); Producer<String, String> producer = producer(cluster)) {
            createTopic(admin, topic, 2, 1, 0L, 0L);
            produce(producer, topic, 1, "old-0", "old-1");
            for (String reset : resets) {
                String groupId = "scenario-offsets-group-" + protocol + "-" + reset;
                joinAndCommit(cluster, groupConfig(groupId, protocol, reset), tail, committed);
                assertEquals(committed, committedOffsets(admin, groupId).get(tail).offset());
            }

            // A group whose offset is in the middle of the partition shows when the cleanup has run.
            String probe = "scenario-offsets-probe-" + protocol;
            admin.alterConsumerGroupOffsets(probe, Map.of(tail, new OffsetAndMetadata(1L))).all().get(20, TimeUnit.SECONDS);

            decreaseTo(admin, topic, 1);
            waitForPartitionCount(admin, topic, 1);
            TestUtils.waitForCondition(() -> !committedOffsets(admin, probe).containsKey(tail), WAIT_MS,
                "The offset inside the removed data must be deleted");
            for (String reset : resets) {
                String groupId = "scenario-offsets-group-" + protocol + "-" + reset;
                TestUtils.waitForCondition(() -> committedOffsets(admin, groupId).containsKey(tail) == readToTheEnd, WAIT_MS,
                    "Only an offset at the end of the removed partition must be kept for " + groupId);
            }
            increaseTo(admin, topic, 2);
            waitForActive(admin, topic, 2);
            // The recreated partition holds more records than the old offsets, starting where the old one ended.
            assertEquals(6L, produce(producer, topic, 1, "new-0", "new-1", "new-2", "new-3", "new-4"));

            for (String reset : resets) {
                String groupId = "scenario-offsets-group-" + protocol + "-" + reset;
                if (readToTheEnd) {
                    assertEquals(2L, committedOffsets(admin, groupId).get(tail).offset(),
                        "The offset at the end of the removed partition must be kept for " + groupId);
                } else {
                    assertFalse(committedOffsets(admin, groupId).containsKey(tail));
                }
                boolean readsEverything = readToTheEnd || reset.equals("earliest");
                List<Long> offsets = rejoinAndRead(cluster, groupConfig(groupId, protocol, reset), tail, readsEverything);
                // The reset policy latest starts at the end, as it does for any position that is out of range.
                assertEquals(readsEverything ? List.of(2L, 3L, 4L, 5L, 6L) : List.of(), offsets, groupId);
                assertEquals(7L, committedOffsets(admin, groupId).get(tail).offset(), groupId);
            }
        }
    }

    /**
     * Let a group join, read what its reset policy gives it, and commit the given offset for the partition.
     */
    private static void joinAndCommit(ClusterInstance cluster, Map<String, Object> config, TopicPartition partition,
                                      long offset) throws Exception {
        try (Consumer<String, String> consumer = consumer(cluster, config)) {
            consumer.subscribe(List.of(partition.topic()));
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100));
                return consumer.assignment().size() == 2;
            }, WAIT_MS, "The group must join before the partition is removed");
            consumer.commitSync(Map.of(partition, new OffsetAndMetadata(offset)));
        }
    }

    /**
     * Let the group join again and read the recreated partition, or find its end if it is not expected to read
     * anything, and commit its position. Returns the offsets of the records that it read from the partition.
     */
    private static List<Long> rejoinAndRead(ClusterInstance cluster, Map<String, Object> config, TopicPartition partition,
                                            boolean readsEverything) throws Exception {
        try (Consumer<String, String> consumer = consumer(cluster, config)) {
            consumer.subscribe(List.of(partition.topic()));
            List<Long> offsets = new ArrayList<>();
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100)).forEach(record -> {
                    if (record.partition() == partition.partition()) {
                        offsets.add(record.offset());
                    }
                });
                return readsEverything ? offsets.size() >= 5 : consumer.assignment().size() == 2 && consumer.position(partition) == 7L;
            }, WAIT_MS, () -> "The group read the offsets " + offsets + " from the recreated partition");
            consumer.commitSync();
            return offsets;
        }
    }

    private static Map<String, Object> groupConfig(String groupId, String protocol, String reset) {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        config.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, protocol);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, reset);
        return config;
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV1)
    @Timeout(300)
    public void deletionBecomesAvailableWhenTheMetadataVersionIsUpgraded(ClusterInstance cluster) throws Exception {
        String topic = "scenario-upgrade";
        String draining = "scenario-upgrade-draining";
        try (Admin admin = cluster.admin(); Producer<String, String> producer = producer(cluster)) {
            createTopic(admin, topic, 2, 1, 0L, 0L);
            createTopic(admin, draining, 2, 1, 600000L, 600000L);
            assertEquals(0L, produce(producer, topic, 1, "before-upgrade"));

            // Before the upgrade the request is refused, also for validation, and nothing starts draining.
            assertFails(UnsupportedVersionException.class,
                admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(1))).all());
            assertFails(UnsupportedVersionException.class,
                admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(1)),
                    new DeletePartitionsOptions().validateOnly(true)).all());
            cluster.ensureConsistentMetadata();
            assertEquals(NOT_DRAINING, partition(admin, topic, 1).drainState());
            assertEquals(1L, produce(producer, topic, 1, "still-writable"));

            admin.updateFeatures(Map.of(MetadataVersion.FEATURE_NAME,
                new FeatureUpdate(MetadataVersion.IBP_4_5_IV2.featureLevel(), FeatureUpdate.UpgradeType.UPGRADE)),
                new UpdateFeaturesOptions()).all().get(20, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> {
                try {
                    decreaseTo(admin, topic, 1);
                    return true;
                } catch (ExecutionException e) {
                    return false;
                }
            }, WAIT_MS, "Deletion must be accepted once the metadata version supports it");
            waitForPartitionCount(admin, topic, 1);

            // While a partition is draining, the cluster cannot go back to a version that cannot describe it.
            decreaseTo(admin, draining, 1);
            waitForDrainState(admin, draining, 1, WRITE_GRACE);
            assertThrows(ExecutionException.class, () -> admin.updateFeatures(Map.of(MetadataVersion.FEATURE_NAME,
                new FeatureUpdate(MetadataVersion.IBP_4_4_IV1.featureLevel(), FeatureUpdate.UpgradeType.SAFE_DOWNGRADE)),
                new UpdateFeaturesOptions()).all().get(20, TimeUnit.SECONDS));
            cluster.ensureConsistentMetadata();
            assertEquals(WRITE_GRACE, partition(admin, draining, 1).drainState());
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, brokers = 3)
    @Timeout(300)
    public void drainDoesNotWaitForMinInSyncReplicas(ClusterInstance cluster) throws Exception {
        String topic = "scenario-min-isr";
        try (Admin admin = cluster.admin()) {
            Map<String, String> configs = new HashMap<>();
            configs.put(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0");
            configs.put(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0");
            configs.put(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2");
            createTopic(admin, new NewTopic(topic, 2, (short) 3).configs(configs));
            try (Producer<String, String> producer = producer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
                produce(producer, topic, List.of(1), "tail", 5);
            }
            int leader = partition(admin, topic, 1).leader().id();

            // Both followers stop: the tail is left with fewer in-sync replicas than its topic requires for writes.
            List<Integer> followers = cluster.brokerIds().stream().filter(id -> id != leader).toList();
            followers.forEach(cluster::shutdownBroker);
            TestUtils.waitForCondition(() -> partition(admin, topic, 1).isr().size() == 1,
                WAIT_MS, "The stopped replicas must leave the ISR");

            // No transaction is open and the leader's log is fully replicated to its in-sync replicas, which is
            // all that the confirmation needs. The partition is removed.
            decreaseTo(admin, topic, 1);
            waitForPartitionCount(admin, topic, 1);
            waitForLogDirsGone(cluster, topic, 1, followers.get(0), followers.get(1));

            // The followers discard their replicas of the removed partition when they return.
            followers.forEach(cluster::startBroker);
            waitForLogDirsGone(cluster, topic, 1);
            TestUtils.waitForCondition(() -> partition(admin, topic, 0).isr().size() == 3,
                WAIT_MS, "The restarted brokers must rejoin the retained partition");
        }
    }
}
