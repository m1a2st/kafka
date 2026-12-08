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
package org.apache.kafka.clients.consumer;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.PartitionsToDelete;
import org.apache.kafka.clients.admin.ShareGroupDescription;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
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

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Share consumers that are running when partitions are deleted: explicit and implicit acknowledgement, redelivery,
 * and records that are still held when their partition goes away, through draining, removal, recreation of the
 * removed IDs, and reopening of a drain.
 */
@Timeout(1200)
@ClusterTestDefaults(
    types = {Type.KRAFT},
    serverProperties = {
        @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        @ClusterConfigProperty(key = "group.share.max.partition.max.record.locks", value = "10000"),
        @ClusterConfigProperty(key = "group.share.partition.max.record.locks", value = "10000"),
        @ClusterConfigProperty(key = "group.share.record.lock.duration.ms", value = "15000"),
        @ClusterConfigProperty(key = "offsets.topic.replication.factor", value = "1"),
        @ClusterConfigProperty(key = "share.coordinator.state.topic.min.isr", value = "1"),
        @ClusterConfigProperty(key = "share.coordinator.state.topic.num.partitions", value = "3"),
        @ClusterConfigProperty(key = "share.coordinator.state.topic.replication.factor", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.min.isr", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.replication.factor", value = "1"),
        @ClusterConfigProperty(key = "partition.drain.check.interval.ms", value = "200")
    }
)
public class ShareConsumerPartitionDeletionTest extends ShareConsumerTestBase {

    public ShareConsumerPartitionDeletionTest(ClusterInstance cluster) {
        super(cluster);
    }

    /**
     * Everything delivered to one share group, in delivery order.
     */
    private static final class Deliveries {
        final List<String> values = new ArrayList<>();
        final Map<String, Short> maxDeliveryCount = new HashMap<>();
        final Map<String, Long> offsets = new HashMap<>();

        void add(ConsumerRecord<String, String> record) {
            values.add(record.value());
            offsets.put(record.value(), record.offset());
            maxDeliveryCount.merge(record.value(), record.deliveryCount().orElse((short) 0), (a, b) -> a > b ? a : b);
        }

        long count(String prefix) {
            return values.stream().filter(value -> value.startsWith(prefix)).count();
        }
    }

    private ShareConsumer<String, String> shareConsumer(String groupId, String acknowledgementMode) {
        return createShareConsumer(groupId, Map.of(ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, acknowledgementMode),
            new StringDeserializer(), new StringDeserializer());
    }

    private Producer<String, String> stringProducer(Map<String, Object> overrides) {
        Map<String, Object> config = new HashMap<>(overrides);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 300000);
        return createProducer(config);
    }

    private static Set<String> values(String phase, Collection<Integer> partitions, int perPartition) {
        Set<String> values = new HashSet<>();
        for (int partition : partitions) {
            for (int i = 0; i < perPartition; i++) {
                values.add(phase + "-" + partition + "-" + i);
            }
        }
        return values;
    }

    private static void produce(Producer<String, String> producer, String topic, String phase, Collection<Integer> partitions,
                                int perPartition) throws Exception {
        for (int partition : partitions) {
            for (int i = 0; i < perPartition; i++) {
                producer.send(new ProducerRecord<>(topic, partition, "key", phase + "-" + partition + "-" + i))
                    .get(20, TimeUnit.SECONDS);
            }
        }
    }

    /**
     * Poll an explicit-mode consumer until the group has been delivered the expected values, accepting every
     * record except that the named value is released the first time it arrives.
     */
    private static void acceptUntil(ShareConsumer<String, String> consumer, Deliveries deliveries, Set<String> expected,
                                    String releaseOnce, String phase) throws Exception {
        TestUtils.waitForCondition(() -> {
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                deliveries.add(record);
                boolean release = record.value().equals(releaseOnce) && record.deliveryCount().orElse((short) 1) == 1;
                consumer.acknowledge(record, release ? AcknowledgeType.RELEASE : AcknowledgeType.ACCEPT);
            }
            return deliveries.values.containsAll(expected) &&
                (releaseOnce == null || deliveries.maxDeliveryCount.getOrDefault(releaseOnce, (short) 0) >= 2);
        }, 60000, () -> {
            Set<String> missing = new TreeSet<>(expected);
            missing.removeAll(deliveries.values);
            return "The explicit share consumer is missing " + missing + " while " + phase + "; delivery counts " +
                deliveries.maxDeliveryCount;
        });
        consumer.commitSync().forEach((partition, error) ->
            assertEquals(Optional.empty(), error, "Acknowledgement failed for " + partition + " while " + phase));
    }

    /**
     * Poll implicit-mode consumers of one group until, between them, they have been delivered the expected values.
     */
    private static void pollUntil(List<ShareConsumer<String, String>> consumers, Deliveries deliveries, Set<String> expected,
                                  String phase) throws Exception {
        TestUtils.waitForCondition(() -> {
            for (ShareConsumer<String, String> consumer : consumers) {
                consumer.poll(Duration.ofMillis(200)).forEach(deliveries::add);
            }
            return deliveries.values.containsAll(expected);
        }, 60000, () -> {
            Set<String> missing = new TreeSet<>(expected);
            missing.removeAll(deliveries.values);
            return "The implicit share consumers are missing " + missing + " while " + phase;
        });
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(420)
    public void shareGroupsFollowDrainRemovalAndRecreation() throws Exception {
        String topic = "share-lifecycle";
        TopicPartition tail = new TopicPartition(topic, 2);
        for (String group : List.of("share-explicit", "share-implicit", "share-holder")) {
            alterShareAutoOffsetReset(group, "earliest");
        }
        Deliveries explicitDeliveries = new Deliveries();
        Deliveries implicitDeliveries = new Deliveries();
        Deliveries holderDeliveries = new Deliveries();
        try (Admin admin = createAdminClient();
             Producer<String, String> producer = stringProducer(Map.of());
             Producer<String, String> blocker = stringProducer(Map.of(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "share-lifecycle-blocker"));
             ShareConsumer<String, String> explicit = shareConsumer("share-explicit", EXPLICIT);
             ShareConsumer<String, String> implicitA = shareConsumer("share-implicit", IMPLICIT);
             ShareConsumer<String, String> implicitB = shareConsumer("share-implicit", IMPLICIT);
             ShareConsumer<String, String> holder = shareConsumer("share-holder", EXPLICIT)) {
            admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1).configs(Map.of(
                TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0",
                TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0")))).all().get(20, TimeUnit.SECONDS);
            produce(producer, topic, "active", List.of(0, 1, 2), 3);
            // An unresolved transaction in the tail keeps the deleted partition draining while it is examined.
            blocker.initTransactions();
            blocker.beginTransaction();
            blocker.send(new ProducerRecord<>(topic, 2, "key", "draining-2-0")).get(20, TimeUnit.SECONDS);
            admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(1))).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, topic, 1);
            waitForDraining(admin, topic, 2);

            // Groups that start while the partitions are draining are given their records, can acknowledge them
            // in every way, and are redelivered a record that they release.
            Set<String> drainingValues = values("active", List.of(0, 1, 2), 3);
            drainingValues.add("draining-2-0");
            explicit.subscribe(Set.of(topic));
            acceptUntil(explicit, explicitDeliveries, drainingValues, "active-2-1", "draining");
            implicitA.subscribe(Set.of(topic));
            implicitB.subscribe(Set.of(topic));
            pollUntil(List.of(implicitA, implicitB), implicitDeliveries, drainingValues, "draining");

            // One consumer is given records of the tail and still holds them when the partition is removed.
            holder.subscribe(Set.of(topic));
            List<ConsumerRecord<String, String>> held = new ArrayList<>();
            TestUtils.waitForCondition(() -> {
                for (ConsumerRecord<String, String> record : holder.poll(Duration.ofMillis(200))) {
                    holderDeliveries.add(record);
                    if (record.partition() == 2) {
                        held.add(record);
                    } else {
                        holder.acknowledge(record, AcknowledgeType.ACCEPT);
                    }
                }
                return !held.isEmpty();
            }, 60000, "The holding consumer was never given a record of the draining partition");
            holder.commitSync();

            blocker.abortTransaction();
            waitForCount(admin, topic, 1);
            produce(producer, topic, "removed", List.of(0), 4);

            // Acknowledging a record whose partition is gone fails for that record and nothing else: the
            // consumer carries on with the partition that is left.
            held.forEach(record -> holder.acknowledge(record, AcknowledgeType.ACCEPT));
            Map<TopicIdPartition, Optional<KafkaException>> lateAcknowledgement = holder.commitSync();
            lateAcknowledgement.forEach((partition, error) -> {
                assertEquals(2, partition.partition(), "Only records of the removed partition were still held");
                assertTrue(error.isPresent(), "Records of a removed partition cannot be acknowledged: " + lateAcknowledgement);
            });
            Set<String> removedValues = values("removed", List.of(0), 4);
            acceptUntil(holder, holderDeliveries, removedValues, null, "removed, for the holding consumer");
            acceptUntil(explicit, explicitDeliveries, removedValues, "removed-0-2", "removed");
            pollUntil(List.of(implicitA, implicitB), implicitDeliveries, removedValues, "removed");
            assertEquals(4, implicitDeliveries.count("removed-"), "Each record goes to one member of the group: " +
                implicitDeliveries.values);
            TestUtils.waitForCondition(() -> {
                explicit.poll(Duration.ofMillis(200)).forEach(record -> explicit.acknowledge(record, AcknowledgeType.ACCEPT));
                ShareGroupDescription description = admin.describeShareGroups(List.of("share-explicit")).all()
                    .get(20, TimeUnit.SECONDS).get("share-explicit");
                return description.members().stream().allMatch(member ->
                    member.assignment().topicPartitions().equals(Set.of(new TopicPartition(topic, 0))));
            }, 60000, "The share group must stop owning the removed partitions");

            // The removed IDs come back, empty, and are written to. Partition 2 ended at offset 5, after four
            // records and the marker of the aborted transaction, and starts again there. The groups are
            // delivered every new record: their state for the removed data does not apply any more.
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(3))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, topic, 3);
            produce(producer, topic, "recreated", List.of(1, 2), 6);
            Set<String> recreatedValues = values("recreated", List.of(1, 2), 6);
            acceptUntil(explicit, explicitDeliveries, recreatedValues, "recreated-2-3", "recreated");
            acceptUntil(holder, holderDeliveries, recreatedValues, null, "recreated, for the holding consumer");
            pollUntil(List.of(implicitA, implicitB), implicitDeliveries, recreatedValues, "recreated");
            for (Deliveries deliveries : List.of(explicitDeliveries, implicitDeliveries, holderDeliveries)) {
                assertEquals(5L, deliveries.offsets.get("recreated-2-0"));
                assertEquals(10L, deliveries.offsets.get("recreated-2-5"));
                assertEquals(3L, deliveries.offsets.get("recreated-1-0"));
            }
            assertEquals(12, implicitDeliveries.count("recreated-"), "Each record goes to one member of the group: " +
                implicitDeliveries.values);
            waitForNoShareLag(admin, "share-explicit", tail);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void shareGroupKeepsItsDeliveryStateWhenADrainIsReopened() throws Exception {
        String topic = "share-reopen";
        String groupId = "share-reopen-group";
        TopicPartition tail = new TopicPartition(topic, 1);
        alterShareAutoOffsetReset(groupId, "earliest");
        Deliveries deliveries = new Deliveries();
        try (Admin admin = createAdminClient();
             Producer<String, String> producer = stringProducer(Map.of());
             ShareConsumer<String, String> consumer = shareConsumer(groupId, EXPLICIT)) {
            admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1).configs(Map.of(
                TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0",
                TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "600000")))).all().get(20, TimeUnit.SECONDS);
            produce(producer, topic, "active", List.of(1), 4);
            consumer.subscribe(Set.of(topic));

            // Before the deletion, the group accepts three records and gives one back.
            Set<String> accepted = Set.of("active-1-0", "active-1-1", "active-1-2");
            TestUtils.waitForCondition(() -> {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                    deliveries.add(record);
                    consumer.acknowledge(record, accepted.contains(record.value()) ? AcknowledgeType.ACCEPT : AcknowledgeType.RELEASE);
                }
                return deliveries.values.containsAll(values("active", List.of(1), 4));
            }, 60000, "The share group must be given the records before the deletion");
            consumer.commitSync();
            admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(1))).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, topic, 1);

            // While draining, the released record is delivered again and the accepted ones are not.
            deliveries.values.clear();
            acceptUntil(consumer, deliveries, Set.of("active-1-3"), null, "draining");
            assertEquals(List.of("active-1-3"), deliveries.values);
            assertTrue(deliveries.maxDeliveryCount.get("active-1-3") >= 2);
            waitForNoShareLag(admin, groupId, tail);

            // Reopening keeps the partition and with it what the group has already processed.
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(2))).all().get(20, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> !describe(admin, topic).partitions().get(1).isDraining(),
                30000, "The reopened partition must become active");
            assertEquals(4L, producer.send(new ProducerRecord<>(topic, 1, "key", "reopened-1-0")).get(20, TimeUnit.SECONDS).offset());
            producer.send(new ProducerRecord<>(topic, 1, "key", "reopened-1-1")).get(20, TimeUnit.SECONDS);
            deliveries.values.clear();
            acceptUntil(consumer, deliveries, values("reopened", List.of(1), 2), null, "reopened");
            assertEquals(List.of("reopened-1-0", "reopened-1-1"), deliveries.values);
            assertFalse(deliveries.values.stream().anyMatch(value -> value.startsWith("active-")));
            waitForNoShareLag(admin, groupId, tail);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void shareGroupThatWasAwayDuringRemovalAndRecreationIsDeliveredTheNewRecords() throws Exception {
        String topic = "share-away";
        String groupId = "share-away-group";
        alterShareAutoOffsetReset(groupId, "earliest");
        try (Admin admin = createAdminClient(); Producer<String, String> producer = stringProducer(Map.of())) {
            admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1).configs(Map.of(
                TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0",
                TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0")))).all().get(20, TimeUnit.SECONDS);
            produce(producer, topic, "old", List.of(0, 1, 2), 4);

            // The group reads the topic and leaves, with one record of partition 2 given back and not yet
            // delivered again.
            Deliveries before = new Deliveries();
            try (ShareConsumer<String, String> consumer = shareConsumer(groupId, EXPLICIT)) {
                consumer.subscribe(Set.of(topic));
                TestUtils.waitForCondition(() -> {
                    for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                        before.add(record);
                        consumer.acknowledge(record, record.value().equals("old-2-1") ? AcknowledgeType.RELEASE : AcknowledgeType.ACCEPT);
                    }
                    return before.values.containsAll(values("old", List.of(0, 1, 2), 4));
                }, 60000, () -> "The share group was not delivered the records before the removal: " + before.values);
                consumer.commitSync();
            }

            // While the group is away, the tail is removed and created again, and every partition is written to.
            admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(1))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, topic, 1);
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(3))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, topic, 3);
            produce(producer, topic, "new", List.of(0, 1, 2), 3);

            // The group neither saw the removal nor the recreation. Its state for the removed data does not
            // apply to the recreated partitions: it is delivered every new record, and nothing of the old ones.
            Deliveries after = new Deliveries();
            try (ShareConsumer<String, String> consumer = shareConsumer(groupId, EXPLICIT)) {
                consumer.subscribe(Set.of(topic));
                acceptUntil(consumer, after, values("new", List.of(0, 1, 2), 3), null, "back after the recreation");
            }
            assertEquals(0, after.count("old-"), "Records of the removed partitions were delivered: " + after.values);
            // Each partition goes on at the offset at which it ended.
            for (int partition = 0; partition < 3; partition++) {
                assertEquals(4L, after.offsets.get("new-" + partition + "-0"), "Partition " + partition);
                waitForNoShareLag(admin, groupId, new TopicPartition(topic, partition));
            }
        }
    }

    /**
     * Wait until the group has nothing left to be delivered from the partition.
     */
    private void waitForNoShareLag(Admin admin, String groupId, TopicPartition partition) throws Exception {
        TestUtils.waitForCondition(() -> {
            var info = sharePartitionOffsetInfo(admin, groupId, partition);
            return info != null && info.lag().isPresent() && info.lag().get() == 0L;
        }, 30000, () -> {
            try {
                var info = sharePartitionOffsetInfo(admin, groupId, partition);
                return "Share group " + groupId + " in " + partition + " has " +
                    (info == null ? "no offset information" : "start offset " + info.startOffset() + " and lag " + info.lag());
            } catch (Exception e) {
                return "Share offsets of " + groupId + " in " + partition + " cannot be read: " + e;
            }
        });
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
