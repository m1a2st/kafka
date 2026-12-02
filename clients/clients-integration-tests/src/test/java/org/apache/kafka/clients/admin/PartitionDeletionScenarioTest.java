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
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.PartitionOperationInProgressException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Partition deletion scenarios that need a running cluster: failures of the controller, of the partition leader
 * and of a follower in the middle of a deletion, and repeated deletion and recreation of the same partition IDs.
 * The brokers check their draining partitions far more often than the default, which also exercises the setting.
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
        @ClusterConfigProperty(key = "partition.drain.confirmation.interval.ms", value = "200")
    }
)
public class PartitionDeletionScenarioTest {
    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2)
    @Timeout(300)
    public void repeatedShrinkAndRecreateKeepsEveryIncarnationSeparate(ClusterInstance cluster) throws Exception {
        String topic = "scenario-repeated-recreation";
        try (Admin admin = cluster.admin(); Producer<String, String> producer = stringProducer(cluster, Map.of())) {
            createTopic(admin, topic, 3, 1, 0);
            int previousLeaderEpoch = -1;
            for (int cycle = 0; cycle < 3; cycle++) {
                // Every incarnation of partition 2 starts empty, above the leader epochs of the one before it.
                assertEquals(0L, producer.send(new ProducerRecord<>(topic, 2, "key", "cycle-" + cycle + "-a"))
                    .get(20, TimeUnit.SECONDS).offset());
                assertEquals(1L, producer.send(new ProducerRecord<>(topic, 2, "key", "cycle-" + cycle + "-b"))
                    .get(20, TimeUnit.SECONDS).offset());
                int leaderEpoch = leaderEpoch(admin, topic, 2);
                assertTrue(leaderEpoch > previousLeaderEpoch,
                    "Incarnation " + cycle + " started at leader epoch " + leaderEpoch + " after " + previousLeaderEpoch);
                previousLeaderEpoch = leaderEpoch;
                assertEquals(List.of("cycle-" + cycle + "-a", "cycle-" + cycle + "-b"),
                    consumePartition(cluster, topic, 2, 2));
                // The partition that is never removed keeps accumulating.
                assertEquals((long) cycle, producer.send(new ProducerRecord<>(topic, 0, "key", "retained-" + cycle))
                    .get(20, TimeUnit.SECONDS).offset());
                if (cycle < 2) {
                    // From the second cycle on, the leader confirms a partition that is itself a recreation.
                    admin.deletePartitions(Map.of(topic, 2)).all().get(20, TimeUnit.SECONDS);
                    waitForCount(admin, topic, 2);
                    verifyLogDirsGone(cluster, topic, 2);
                    admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(3))).all().get(20, TimeUnit.SECONDS);
                    waitForCount(admin, topic, 3);
                }
            }
            assertEquals(List.of("retained-0", "retained-1", "retained-2"), consumePartition(cluster, topic, 0, 3));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2, controllers = 3)
    @Timeout(300)
    public void controllerFailoverDuringDrainNeitherLosesNorShortcutsTheRemoval(ClusterInstance cluster) throws Exception {
        String ready = "scenario-failover-ready";
        String blocked = "scenario-failover-blocked";
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = stringProducer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "scenario-failover-transaction"))) {
            createTopic(admin, ready, 2, 1, 0);
            createTopic(admin, blocked, 2, 1, 0);
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(blocked, 1, "key", "unresolved")).get(20, TimeUnit.SECONDS);

            admin.deletePartitions(Map.of(ready, 1, blocked, 1)).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, blocked, 1);
            shutdownActiveController(cluster);

            // The controller that takes over removes the partition that is safe, whether its confirmation was
            // written before the failover or is sent again afterwards.
            waitForCount(admin, ready, 1);
            TopicDescription description = describe(admin, blocked);
            assertEquals(2, description.partitions().size(),
                "A new controller must not remove a partition whose transaction is unresolved");
            assertTrue(description.partitions().get(1).isDraining());

            producer.commitTransaction();
            waitForCount(admin, blocked, 1);

            // The cluster keeps working under the new controller.
            admin.createPartitions(Map.of(blocked, NewPartitions.increaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, blocked, 2);
            producer.beginTransaction();
            assertEquals(0L, producer.send(new ProducerRecord<>(blocked, 1, "key", "after-failover"))
                .get(20, TimeUnit.SECONDS).offset());
            producer.commitTransaction();
            assertEquals(List.of("after-failover"), consumePartition(cluster, blocked, 1, 1));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2, brokers = 3)
    @Timeout(300)
    public void leaderFailureDuringDrainIsConfirmedByTheNewLeader(ClusterInstance cluster) throws Exception {
        String topic = "scenario-leader-failure";
        try (Admin admin = cluster.admin()) {
            createTopic(admin, topic, 2, 3, 15000);
            try (Producer<String, String> producer = stringProducer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
                for (int i = 0; i < 5; i++) {
                    producer.send(new ProducerRecord<>(topic, 1, "key", "tail-" + i)).get(20, TimeUnit.SECONDS);
                }
            }
            admin.deletePartitions(Map.of(topic, 1)).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, topic, 1);

            // The leader fails within the drain timeout, so the partition is still there when it does.
            int failedLeader = describe(admin, topic).partitions().get(1).leader().id();
            cluster.shutdownBroker(failedLeader);
            TestUtils.waitForCondition(() -> {
                List<TopicPartitionInfo> partitions = describe(admin, topic).partitions();
                if (partitions.size() < 2) {
                    return true;
                }
                Node leader = partitions.get(1).leader();
                return leader != null && leader.id() != failedLeader;
            }, 30000, "Another replica must take over the draining partition");

            waitForCount(admin, topic, 1);
            verifyLogDirsGone(cluster, topic, 1, failedLeader);

            // The failed broker missed the removal. When it returns, it discards its replica of the removed partition
            // and rejoins the partition that was kept.
            cluster.startBroker(failedLeader);
            verifyLogDirsGone(cluster, topic, 1);
            TestUtils.waitForCondition(() -> describe(admin, topic).partitions().get(0).isr().size() == 3,
                60000, "The restarted broker must rejoin the retained partition");
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2, brokers = 2)
    @Timeout(300)
    public void replicaThatMissedRemovalAndRecreationStartsTheNewIncarnationEmpty(ClusterInstance cluster) throws Exception {
        String topic = "scenario-missed-recreation";
        try (Admin admin = cluster.admin()) {
            createTopic(admin, topic, 2, 2, 0);
            try (Producer<String, String> producer = stringProducer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
                for (int i = 0; i < 5; i++) {
                    producer.send(new ProducerRecord<>(topic, 1, "key", "old-" + i)).get(20, TimeUnit.SECONDS);
                }
            }
            int alive = describe(admin, topic).partitions().get(1).leader().id();
            int offline = cluster.brokerIds().stream().filter(id -> id != alive).findFirst().orElseThrow();
            // Both replicas hold the five old records when one of them goes away.
            TestUtils.waitForCondition(() -> describe(admin, topic).partitions().get(1).isr().size() == 2,
                30000, "Both replicas must be in sync before one is stopped");
            cluster.shutdownBroker(offline);
            TestUtils.waitForCondition(() -> describe(admin, topic).partitions().get(1).isr().size() == 1,
                30000, "The stopped replica must leave the ISR");

            // While it is away, the partition is removed and its ID is created again with new records.
            admin.deletePartitions(Map.of(topic, 1)).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, topic, 1);
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(2, List.of(List.of(alive, offline)))))
                .all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, topic, 2);
            try (Producer<String, String> producer = stringProducer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
                for (int i = 0; i < 3; i++) {
                    assertEquals((long) i, producer.send(new ProducerRecord<>(topic, 1, "key", "new-" + i))
                        .get(20, TimeUnit.SECONDS).offset());
                }
            }

            // The returning broker still has the old incarnation on disk, under the same topic ID and partition ID.
            cluster.startBroker(offline);
            TestUtils.waitForCondition(() -> describe(admin, topic).partitions().get(1).isr().size() == 2,
                60000, "The restarted broker must catch up on the recreated partition");

            // Make it the only source of the partition's data: it must serve the new incarnation and nothing else.
            cluster.shutdownBroker(alive);
            TestUtils.waitForCondition(() -> {
                Node leader = describe(admin, topic).partitions().get(1).leader();
                return leader != null && leader.id() == offline;
            }, 30000, "The restarted broker must take over the recreated partition");
            TopicPartition recreated = new TopicPartition(topic, 1);
            assertEquals(3L, admin.listOffsets(Map.of(recreated, OffsetSpec.latest())).partitionResult(recreated)
                .get(20, TimeUnit.SECONDS).offset());
            assertEquals(0L, admin.listOffsets(Map.of(recreated, OffsetSpec.earliest())).partitionResult(recreated)
                .get(20, TimeUnit.SECONDS).offset());
            assertEquals(List.of("new-0", "new-1", "new-2"), consumePartition(cluster, topic, 1, 3));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2)
    @Timeout(300)
    public void topicDeletionDuringDrainLeavesNothingBehind(ClusterInstance cluster) throws Exception {
        String topic = "scenario-topic-deletion";
        try (Admin admin = cluster.admin(); Producer<String, String> producer = stringProducer(cluster, Map.of())) {
            createTopic(admin, topic, 3, 1, 600000);
            producer.send(new ProducerRecord<>(topic, 2, "key", "first-topic")).get(20, TimeUnit.SECONDS);
            admin.deletePartitions(Map.of(topic, 1)).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, topic, 2);

            admin.deleteTopics(List.of(topic)).all().get(20, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> {
                ExecutionException e = assertThrows(ExecutionException.class,
                    () -> admin.describeTopics(List.of(topic)).allTopicNames().get(20, TimeUnit.SECONDS));
                return e.getCause() instanceof UnknownTopicOrPartitionException;
            }, 30000, "The topic must be deleted while its partitions are draining");
            for (int partition = 0; partition < 3; partition++) {
                verifyLogDirsGone(cluster, topic, partition);
            }

            // A topic that reuses the name is not draining, starts empty, and can be shrunk like any other. That
            // removal also shows that the controller's removal task survived the drains of the deleted topic.
            createTopic(admin, topic, 3, 1, 0);
            for (TopicPartitionInfo partition : describe(admin, topic).partitions()) {
                assertFalse(partition.isDraining());
            }
            assertEquals(0L, producer.send(new ProducerRecord<>(topic, 2, "key", "second-topic"))
                .get(20, TimeUnit.SECONDS).offset());
            assertEquals(List.of("second-topic"), consumePartition(cluster, topic, 2, 1));
            admin.deletePartitions(Map.of(topic, 2)).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, topic, 2);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2)
    @Timeout(300)
    public void committedTransactionReleasesTheDrain(ClusterInstance cluster) throws Exception {
        String blocked = "scenario-commit-blocked";
        String control = "scenario-commit-control";
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = stringProducer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "scenario-commit-transaction"))) {
            createTopic(admin, blocked, 2, 1, 0);
            createTopic(admin, control, 2, 1, 0);
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(blocked, 0, "key", "kept")).get(20, TimeUnit.SECONDS);
            producer.send(new ProducerRecord<>(blocked, 1, "key", "in-the-tail")).get(20, TimeUnit.SECONDS);

            admin.deletePartitions(Map.of(blocked, 1, control, 1)).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, control, 1);
            assertTrue(describe(admin, blocked).partitions().get(1).isDraining());

            // The commit marker is the one write that a draining partition still accepts.
            producer.commitTransaction();
            waitForCount(admin, blocked, 1);
            assertEquals(List.of("kept"), consumePartition(cluster, blocked, 0, 1));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2)
    @Timeout(300)
    public void forcingABlockedDrainRemovesItWithoutWaitingForTheTransaction(ClusterInstance cluster) throws Exception {
        String blocked = "scenario-force-upgrade-blocked";
        String control = "scenario-force-upgrade-control";
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = stringProducer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "scenario-force-upgrade-transaction"))) {
            createTopic(admin, blocked, 2, 1, 0);
            createTopic(admin, control, 2, 1, 0);
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(blocked, 1, "key", "unresolved")).get(20, TimeUnit.SECONDS);

            admin.deletePartitions(Map.of(blocked, 1, control, 1)).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, control, 1);
            assertEquals(2, describe(admin, blocked).partitions().size());

            // The same request without force is refused; with force it upgrades the drain that is under way.
            ExecutionException e = assertThrows(ExecutionException.class,
                () -> admin.deletePartitions(Map.of(blocked, 1)).all().get(20, TimeUnit.SECONDS));
            assertInstanceOf(PartitionOperationInProgressException.class, e.getCause());
            admin.deletePartitions(Map.of(blocked, 1), new DeletePartitionsOptions().force(true))
                .all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, blocked, 1);

            producer.abortTransaction();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(blocked, 0, "key", "after-force")).get(20, TimeUnit.SECONDS);
            producer.commitTransaction();
            assertEquals(List.of("after-force"), consumePartition(cluster, blocked, 0, 1));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2)
    @Timeout(300)
    public void offsetsCommittedDuringADrainSurviveReopening(ClusterInstance cluster) throws Exception {
        String topic = "scenario-commit-during-drain";
        String groupId = "scenario-commit-during-drain-group";
        TopicPartition tail = new TopicPartition(topic, 1);
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = stringProducer(cluster, Map.of());
             Consumer<String, String> consumer = stringConsumer(cluster, Map.of(ConsumerConfig.GROUP_ID_CONFIG, groupId))) {
            createTopic(admin, topic, 2, 1, 600000);
            for (int i = 0; i < 3; i++) {
                producer.send(new ProducerRecord<>(topic, 1, "key", "before-" + i)).get(20, TimeUnit.SECONDS);
            }
            admin.deletePartitions(Map.of(topic, 1)).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, topic, 1);

            // A group can finish reading a draining partition and record how far it got.
            consumer.subscribe(List.of(topic));
            List<String> values = new ArrayList<>();
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100)).forEach(record -> values.add(record.value()));
                return values.size() == 3;
            }, 30000, "The group must read the records left in the draining partition");
            consumer.commitSync();
            assertEquals(3L, admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata()
                .get(20, TimeUnit.SECONDS).get(tail).offset());

            // Reopening keeps the partition, so the group carries on from its committed position.
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(2))).all().get(20, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> !describe(admin, topic).partitions().get(1).isDraining(),
                30000, "The reopened partition must become active");
            assertEquals(3L, producer.send(new ProducerRecord<>(topic, 1, "key", "after"))
                .get(20, TimeUnit.SECONDS).offset());
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100)).forEach(record -> values.add(record.value()));
                return values.size() == 4;
            }, 30000, "The group must continue reading the reopened partition");
            assertEquals(List.of("before-0", "before-1", "before-2", "after"), values);
            assertEquals(3L, admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata()
                .get(20, TimeUnit.SECONDS).get(tail).offset());
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2)
    @Timeout(300)
    public void classicGroupDoesNotApplyOffsetsOfARemovedIncarnationToItsSuccessor(ClusterInstance cluster) throws Exception {
        verifyOffsetsDoNotReachTheNextIncarnation(cluster, "classic");
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2)
    @Timeout(300)
    public void consumerGroupDoesNotApplyOffsetsOfARemovedIncarnationToItsSuccessor(ClusterInstance cluster) throws Exception {
        verifyOffsetsDoNotReachTheNextIncarnation(cluster, "consumer");
    }

    private static void verifyOffsetsDoNotReachTheNextIncarnation(ClusterInstance cluster, String protocol) throws Exception {
        String topic = "scenario-offsets-" + protocol;
        String groupId = "scenario-offsets-group-" + protocol;
        TopicPartition tail = new TopicPartition(topic, 1);
        Map<String, Object> groupConfig = Map.of(
            ConsumerConfig.GROUP_ID_CONFIG, groupId, ConsumerConfig.GROUP_PROTOCOL_CONFIG, protocol);
        try (Admin admin = cluster.admin(); Producer<String, String> producer = stringProducer(cluster, Map.of())) {
            createTopic(admin, topic, 2, 1, 0);
            for (int i = 0; i < 2; i++) {
                producer.send(new ProducerRecord<>(topic, 1, "key", "old-" + i)).get(20, TimeUnit.SECONDS);
            }
            // The group reads the first incarnation to its end and commits offset 2, then goes away.
            try (Consumer<String, String> consumer = stringConsumer(cluster, groupConfig)) {
                consumer.subscribe(List.of(topic));
                List<String> values = new ArrayList<>();
                TestUtils.waitForCondition(() -> {
                    consumer.poll(Duration.ofMillis(100)).forEach(record -> values.add(record.value()));
                    return values.size() == 2;
                }, 30000, "The group must read the first incarnation");
                consumer.commitSync();
            }
            assertEquals(2L, admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata()
                .get(20, TimeUnit.SECONDS).get(tail).offset());

            admin.deletePartitions(Map.of(topic, 1)).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, topic, 1);
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, topic, 2);
            // The second incarnation holds more records than the committed offset, so an offset carried over from
            // the first one would be in range and would silently skip the first two of them.
            for (int i = 0; i < 5; i++) {
                producer.send(new ProducerRecord<>(topic, 1, "key", "new-" + i)).get(20, TimeUnit.SECONDS);
            }
            assertFalse(admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata()
                .get(20, TimeUnit.SECONDS).containsKey(tail), "The committed offset belongs to a partition that is gone");

            try (Consumer<String, String> consumer = stringConsumer(cluster, groupConfig)) {
                consumer.subscribe(List.of(topic));
                List<String> values = new ArrayList<>();
                TestUtils.waitForCondition(() -> {
                    consumer.poll(Duration.ofMillis(100)).forEach(record -> {
                        if (record.partition() == 1) {
                            values.add(record.value());
                        }
                    });
                    return values.size() >= 5;
                }, 30000, "The group must read the recreated partition from its beginning but read " + values);
                assertEquals(List.of("new-0", "new-1", "new-2", "new-3", "new-4"), values);
                consumer.commitSync();
            }
            assertEquals(5L, admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata()
                .get(20, TimeUnit.SECONDS).get(tail).offset());
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV1)
    @Timeout(300)
    public void deletionBecomesAvailableWhenTheMetadataVersionIsUpgraded(ClusterInstance cluster) throws Exception {
        String topic = "scenario-upgrade";
        String draining = "scenario-upgrade-draining";
        try (Admin admin = cluster.admin(); Producer<String, String> producer = stringProducer(cluster, Map.of())) {
            createTopic(admin, topic, 2, 1, 0);
            createTopic(admin, draining, 2, 1, 600000);
            producer.send(new ProducerRecord<>(topic, 1, "key", "before-upgrade")).get(20, TimeUnit.SECONDS);

            // Before the upgrade the request is refused and nothing starts draining.
            ExecutionException refused = assertThrows(ExecutionException.class,
                () -> admin.deletePartitions(Map.of(topic, 1)).all().get(20, TimeUnit.SECONDS));
            assertInstanceOf(UnsupportedVersionException.class, refused.getCause());
            assertFalse(describe(admin, topic).partitions().get(1).isDraining());
            assertEquals(1L, producer.send(new ProducerRecord<>(topic, 1, "key", "still-writable"))
                .get(20, TimeUnit.SECONDS).offset());

            admin.updateFeatures(Map.of(MetadataVersion.FEATURE_NAME,
                new FeatureUpdate(MetadataVersion.IBP_4_4_IV2.featureLevel(), FeatureUpdate.UpgradeType.UPGRADE)),
                new UpdateFeaturesOptions()).all().get(20, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> {
                try {
                    admin.deletePartitions(Map.of(topic, 1)).all().get(20, TimeUnit.SECONDS);
                    return true;
                } catch (ExecutionException e) {
                    return false;
                }
            }, 30000, "Deletion must be accepted once the metadata version supports it");
            waitForCount(admin, topic, 1);

            // While a partition is draining, the cluster cannot go back to a version that cannot describe it.
            admin.deletePartitions(Map.of(draining, 1)).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, draining, 1);
            assertThrows(ExecutionException.class, () -> admin.updateFeatures(Map.of(MetadataVersion.FEATURE_NAME,
                new FeatureUpdate(MetadataVersion.IBP_4_4_IV1.featureLevel(), FeatureUpdate.UpgradeType.SAFE_DOWNGRADE)),
                new UpdateFeaturesOptions()).all().get(20, TimeUnit.SECONDS));
            assertTrue(describe(admin, draining).partitions().get(1).isDraining());
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2, brokers = 3)
    @Timeout(300)
    public void drainWaitsForEnoughInSyncReplicas(ClusterInstance cluster) throws Exception {
        String topic = "scenario-min-isr";
        String control = "scenario-min-isr-control";
        try (Admin admin = cluster.admin()) {
            admin.createTopics(List.of(new NewTopic(topic, 2, (short) 3).configs(Map.of(
                TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0", TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2"))))
                .all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, topic, 2);
            try (Producer<String, String> producer = stringProducer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
                for (int i = 0; i < 5; i++) {
                    producer.send(new ProducerRecord<>(topic, 1, "key", "tail-" + i)).get(20, TimeUnit.SECONDS);
                }
            }
            int leader = describe(admin, topic).partitions().get(1).leader().id();
            // A second topic that lives only on that broker shows when the controller's removal has run.
            admin.createTopics(List.of(new NewTopic(control, Map.of(0, List.of(leader), 1, List.of(leader)))
                .configs(Map.of(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0")))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, control, 2);

            // Both followers stop: the tail is left with fewer in-sync replicas than its topic requires.
            List<Integer> followers = cluster.brokerIds().stream().filter(id -> id != leader).toList();
            followers.forEach(cluster::shutdownBroker);
            TestUtils.waitForCondition(() -> describe(admin, topic).partitions().get(1).isr().size() == 1,
                30000, "The stopped replicas must leave the ISR");
            admin.deletePartitions(Map.of(topic, 1, control, 1)).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, control, 1);
            TopicDescription description = describe(admin, topic);
            assertEquals(2, description.partitions().size(),
                "A partition without enough in-sync replicas must not be removed on its leader's word alone");
            assertTrue(description.partitions().get(1).isDraining());

            // When they return and catch up, the leader can confirm and the partition is removed everywhere.
            followers.forEach(cluster::startBroker);
            waitForCount(admin, topic, 1);
            verifyLogDirsGone(cluster, topic, 1);
        }
    }

    private static void shutdownActiveController(ClusterInstance cluster) throws Exception {
        var active = cluster.controllers().values().stream()
            .filter(controller -> controller.controller().isActive()).findFirst().orElseThrow();
        active.shutdown();
        TestUtils.waitForCondition(() -> cluster.controllers().values().stream()
                .anyMatch(controller -> controller != active && controller.controller().isActive()),
            30000, "Another controller must become active");
    }

    private static void verifyLogDirsGone(ClusterInstance cluster, String topic, int partition, int... exceptBrokers)
        throws Exception {
        TestUtils.waitForCondition(() -> cluster.brokers().entrySet().stream()
                .filter(entry -> Arrays.stream(exceptBrokers).noneMatch(id -> id == entry.getKey()))
                .allMatch(entry -> entry.getValue().config().logDirs().stream()
                    .noneMatch(logDir -> new File(logDir, topic + "-" + partition).exists())),
            60000, "The log directory of " + topic + "-" + partition + " must be deleted");
    }

    private static Producer<String, String> stringProducer(ClusterInstance cluster, Map<String, Object> overrides) {
        Map<String, Object> config = new HashMap<>(overrides);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 20000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 15000);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000);
        config.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 120000);
        return cluster.producer(config);
    }

    private static Consumer<String, String> stringConsumer(ClusterInstance cluster, Map<String, Object> overrides) {
        Map<String, Object> config = new HashMap<>(overrides);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        return cluster.consumer(config);
    }

    private static int leaderEpoch(Admin admin, String topic, int partition) throws Exception {
        TopicPartition topicPartition = new TopicPartition(topic, partition);
        return admin.listOffsets(Map.of(topicPartition, OffsetSpec.latest())).partitionResult(topicPartition)
            .get(20, TimeUnit.SECONDS).leaderEpoch().orElseThrow();
    }

    private static List<String> consumePartition(ClusterInstance cluster, String topic, int partition, int expected)
        throws Exception {
        try (Consumer<String, String> consumer = stringConsumer(cluster, Map.of())) {
            TopicPartition topicPartition = new TopicPartition(topic, partition);
            consumer.assign(List.of(topicPartition));
            consumer.seekToBeginning(List.of(topicPartition));
            List<String> values = new ArrayList<>();
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100)).forEach(record -> values.add(record.value()));
                return values.size() >= expected;
            }, 30000, "Expected " + expected + " records in " + topicPartition + " but read " + values);
            // Anything beyond the expected records would show up in one more poll.
            consumer.poll(Duration.ofMillis(500)).forEach(record -> values.add(record.value()));
            assertEquals(expected, values.size(), "Unexpected records in " + topicPartition + ": " + values);
            return values;
        }
    }

    private static void createTopic(Admin admin, String topic, int count, int replicationFactor, long drainTimeoutMs)
        throws Exception {
        NewTopic newTopic = new NewTopic(topic, count, (short) replicationFactor)
            .configs(Map.of(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, Long.toString(drainTimeoutMs)));
        admin.createTopics(List.of(newTopic)).all().get(20, TimeUnit.SECONDS);
        waitForCount(admin, topic, count);
    }

    private static TopicDescription describe(Admin admin, String topic) throws Exception {
        return admin.describeTopics(List.of(topic)).allTopicNames().get(20, TimeUnit.SECONDS).get(topic);
    }

    private static void waitForCount(Admin admin, String topic, int expected) throws Exception {
        TestUtils.waitForCondition(() -> describe(admin, topic).partitions().size() == expected,
            90000, "Expected " + expected + " physical partitions in " + topic);
    }

    private static void waitForDraining(Admin admin, String topic, int partition) throws Exception {
        TestUtils.waitForCondition(() -> {
            TopicDescription description = describe(admin, topic);
            return description.partitions().size() > partition && description.partitions().get(partition).isDraining();
        }, 30000, "Expected draining partition " + topic + "-" + partition);
    }
}
