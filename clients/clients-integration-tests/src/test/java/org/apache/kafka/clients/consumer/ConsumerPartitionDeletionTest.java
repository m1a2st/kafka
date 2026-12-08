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
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Consumers that are already running when partitions are deleted, under both group protocols: every assignor,
 * pattern subscriptions, static members, rebalance listeners and manual assignment, through draining, removal
 * and recreation of the removed IDs.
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
        @ClusterConfigProperty(key = "group.consumer.min.heartbeat.interval.ms", value = "1000"),
        @ClusterConfigProperty(key = "group.consumer.heartbeat.interval.ms", value = "1000"),
        @ClusterConfigProperty(key = "partition.drain.check.interval.ms", value = "200")
    }
)
public class ConsumerPartitionDeletionTest {
    private static final String TOPIC = "consumer-lifecycle";
    private static final TopicPartition TP0 = new TopicPartition(TOPIC, 0);
    private static final TopicPartition TP1 = new TopicPartition(TOPIC, 1);
    private static final TopicPartition TP2 = new TopicPartition(TOPIC, 2);
    private static final TopicPartition TP3 = new TopicPartition(TOPIC, 3);
    private static final Set<TopicPartition> ALL = Set.of(TP0, TP1, TP2, TP3);
    private static final Set<TopicPartition> RETAINED = Set.of(TP0, TP1);
    private static final Set<TopicPartition> DELETED = Set.of(TP2, TP3);

    /**
     * An assignor that an application supplies itself, written against the public interface. It deals the
     * partitions of each topic out to the members in turn, relying on the partition count alone: it assumes that
     * partition IDs run from zero to the count, and it keeps no memory of earlier assignments.
     */
    public static class DealingAssignor implements ConsumerPartitionAssignor {
        @Override
        public String name() {
            return "dealing";
        }

        @Override
        public GroupAssignment assign(Cluster metadata, GroupSubscription groupSubscription) {
            Map<String, Subscription> subscriptions = groupSubscription.groupSubscription();
            List<String> members = new ArrayList<>(new TreeSet<>(subscriptions.keySet()));
            Map<String, List<TopicPartition>> partitions = new HashMap<>();
            members.forEach(member -> partitions.put(member, new ArrayList<>()));
            Set<String> topics = new TreeSet<>();
            subscriptions.values().forEach(subscription -> topics.addAll(subscription.topics()));
            int next = 0;
            for (String topic : topics) {
                Integer count = metadata.partitionCountForTopic(topic);
                for (int partition = 0; count != null && partition < count; partition++) {
                    String member = members.get(next++ % members.size());
                    if (subscriptions.get(member).topics().contains(topic)) {
                        partitions.get(member).add(new TopicPartition(topic, partition));
                    }
                }
            }
            Map<String, Assignment> assignment = new HashMap<>();
            partitions.forEach((member, owned) -> assignment.put(member, new Assignment(owned)));
            return new GroupAssignment(assignment);
        }
    }

    /**
     * One consumer of a group, together with everything its rebalance listener was told.
     */
    private static final class Member implements ConsumerRebalanceListener {
        final String name;
        final Consumer<String, String> consumer;
        final List<String> events = new ArrayList<>();
        final Set<TopicPartition> everAssigned = new HashSet<>();
        final Set<TopicPartition> revokedOrLost = new HashSet<>();
        final Set<TopicPartition> assignedSinceMark = new HashSet<>();
        // The partitions whose position the listener committed while they were revoked.
        final Set<TopicPartition> committedWhenRevoked = new HashSet<>();

        final boolean commitWhenRevoked;

        Member(String name, Consumer<String, String> consumer, boolean commitWhenRevoked) {
            this.name = name;
            this.consumer = consumer;
            this.commitWhenRevoked = commitWhenRevoked;
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            events.add("assigned " + new TreeSet<>(partitions.stream().map(TopicPartition::partition).toList()));
            everAssigned.addAll(partitions);
            assignedSinceMark.addAll(partitions);
        }

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            events.add("revoked " + new TreeSet<>(partitions.stream().map(TopicPartition::partition).toList()));
            revokedOrLost.addAll(partitions);
            if (commitWhenRevoked && !partitions.isEmpty()) {
                // What applications commonly do: save their progress on the partitions that they are giving up.
                Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
                partitions.forEach(partition -> offsets.put(partition, new OffsetAndMetadata(consumer.position(partition))));
                consumer.commitSync(offsets);
                committedWhenRevoked.addAll(partitions);
                events.add("committed " + new TreeSet<>(partitions.stream().map(TopicPartition::partition).toList()));
            }
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> partitions) {
            events.add("lost " + new TreeSet<>(partitions.stream().map(TopicPartition::partition).toList()));
            revokedOrLost.addAll(partitions);
        }
    }

    /**
     * A consumer group and the values that its members have read between them.
     */
    private static final class Group {
        final String id;
        final List<Member> members = new ArrayList<>();
        final Set<String> values = new HashSet<>();
        // The offset at which each value was read.
        final Map<String, Long> offsets = new HashMap<>();
        // Failures of poll(), which are fatal unless the test is there to collect them.
        final List<String> pollFailures = new ArrayList<>();
        boolean tolerant = false;
        long longestPollMs = 0;

        Group(String id) {
            this.id = id;
        }

        void poll() {
            for (Member member : members) {
                long start = System.currentTimeMillis();
                try {
                    member.consumer.poll(Duration.ofMillis(20)).forEach(record -> {
                        values.add(record.value());
                        offsets.put(record.value(), record.offset());
                    });
                } catch (RuntimeException e) {
                    if (!tolerant) {
                        throw new AssertionError("poll() failed for " + member.name + " after " + member.events, e);
                    }
                    pollFailures.add(member.name + ": " + e + (e.getCause() == null ? "" : " caused by " + e.getCause()));
                }
                longestPollMs = Math.max(longestPollMs, System.currentTimeMillis() - start);
            }
        }

        Set<TopicPartition> assignment() {
            Set<TopicPartition> assignment = new HashSet<>();
            members.forEach(member -> assignment.addAll(member.consumer.assignment()));
            return assignment;
        }

        /**
         * Whether the members own exactly the expected partitions between them, each partition once, with every
         * member taking part. A member that has not finished joining owns nothing yet.
         */
        boolean assignmentIsExactly(Set<TopicPartition> expected) {
            int owned = members.stream().mapToInt(member -> member.consumer.assignment().size()).sum();
            boolean everyMemberOwnsSomething = members.stream().noneMatch(member -> member.consumer.assignment().isEmpty());
            return assignment().equals(expected) && owned == expected.size() && everyMemberOwnsSomething;
        }

        String describe() {
            StringBuilder description = new StringBuilder(id);
            members.forEach(member -> description.append(" [").append(member.name).append(" owns ")
                .append(new TreeSet<>(member.consumer.assignment().stream().map(TopicPartition::toString).toList()))
                .append(", listener saw ").append(member.events).append("]"));
            return description.toString();
        }
    }

    private static Group group(ClusterInstance cluster, String id, int members, Map<String, Object> config, Object subscription) {
        Group group = new Group(id);
        for (int i = 0; i < members; i++) {
            Map<String, Object> memberConfig = new HashMap<>(config);
            memberConfig.put(ConsumerConfig.GROUP_ID_CONFIG, id);
            memberConfig.put(ConsumerConfig.CLIENT_ID_CONFIG, id + "-" + i);
            if (memberConfig.containsKey(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG)) {
                memberConfig.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, id + "-instance-" + i);
            }
            Member member = new Member(id + "-" + i, stringConsumer(cluster, memberConfig), id.contains("commit-when-revoked"));
            if (subscription instanceof Pattern pattern) {
                member.consumer.subscribe(pattern, member);
            } else if (subscription instanceof SubscriptionPattern pattern) {
                member.consumer.subscribe(pattern, member);
            } else if (subscription instanceof List<?> topicsPerMember) {
                @SuppressWarnings("unchecked")
                List<String> topics = (List<String>) topicsPerMember.get(i);
                member.consumer.subscribe(topics, member);
            } else {
                member.consumer.subscribe(List.of(TOPIC), member);
            }
            group.members.add(member);
        }
        return group;
    }

    /**
     * Every kind of subscribed consumer group that can be configured.
     */
    private static List<Group> groups(ClusterInstance cluster) {
        Map<String, Object> classic = Map.of(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic");
        Map<String, Object> consumer = Map.of(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer");
        List<Group> groups = new ArrayList<>();
        Map<String, String> classicAssignors = new LinkedHashMap<>();
        classicAssignors.put("range", RangeAssignor.class.getName());
        classicAssignors.put("round-robin", RoundRobinAssignor.class.getName());
        classicAssignors.put("sticky", StickyAssignor.class.getName());
        classicAssignors.put("cooperative-sticky", CooperativeStickyAssignor.class.getName());
        classicAssignors.put("custom", DealingAssignor.class.getName());
        classicAssignors.forEach((name, assignor) -> groups.add(group(cluster, "classic-" + name, 2, Map.of(
            ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic",
            ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, assignor), TOPIC)));
        for (String assignor : List.of("uniform", "range")) {
            groups.add(group(cluster, "consumer-" + assignor, 2, Map.of(
                ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer",
                ConsumerConfig.GROUP_REMOTE_ASSIGNOR_CONFIG, assignor), TOPIC));
        }
        groups.add(group(cluster, "classic-pattern", 1, classic, Pattern.compile("consumer-life.*")));
        groups.add(group(cluster, "consumer-pattern", 1, consumer, Pattern.compile("consumer-life.*")));
        groups.add(group(cluster, "consumer-re2j-pattern", 1, consumer, new SubscriptionPattern("consumer-life.*")));
        groups.add(group(cluster, "classic-static", 1, Map.of(
            ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic", ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "set-per-member"), TOPIC));
        groups.add(group(cluster, "consumer-static", 1, Map.of(
            ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer", ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "set-per-member"), TOPIC));
        return groups;
    }

    /**
     * Groups that commit offsets while a rebalance takes partitions away from them: from the listener, as
     * applications commonly do, or automatically.
     */
    private static List<Group> committingGroups(ClusterInstance cluster) {
        List<Group> groups = new ArrayList<>();
        groups.add(group(cluster, "classic-commit-when-revoked", 2, Map.of(
            ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic",
            ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 15000,
            ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, RangeAssignor.class.getName()), TOPIC));
        groups.add(group(cluster, "classic-cooperative-commit-when-revoked", 2, Map.of(
            ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic",
            ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 15000,
            ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, CooperativeStickyAssignor.class.getName()), TOPIC));
        groups.add(group(cluster, "consumer-commit-when-revoked", 2, Map.of(
            ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer",
            ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 15000), TOPIC));
        for (String protocol : List.of("classic", "consumer")) {
            groups.add(group(cluster, protocol + "-auto-commit", 2, Map.of(
                ConsumerConfig.GROUP_PROTOCOL_CONFIG, protocol,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true,
                ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 500), TOPIC));
        }
        groups.forEach(group -> group.tolerant = true);
        return groups;
    }

    private static void pollAll(List<Group> groups) {
        groups.forEach(Group::poll);
    }

    /**
     * Wait until every group owns exactly the expected partitions, each by one member, and has read the values.
     */
    private static void waitForGroups(List<Group> groups, Set<TopicPartition> assignment, Set<String> values, String phase)
        throws Exception {
        TestUtils.waitForCondition(() -> {
            pollAll(groups);
            return groups.stream().allMatch(group -> group.assignmentIsExactly(assignment) && group.values.containsAll(values));
        }, 90000, () -> {
            StringBuilder message = new StringBuilder("Groups that did not settle while " + phase + ":");
            for (Group group : groups) {
                if (!group.assignmentIsExactly(assignment) || !group.values.containsAll(values)) {
                    Set<String> missing = new TreeSet<>(values);
                    missing.removeAll(group.values);
                    message.append("\n  ").append(group.describe()).append(" missing values ").append(missing);
                }
            }
            return message.toString();
        });
    }

    /**
     * Poll until no rebalance listener of any member has been called for a while, so that the rebalances with
     * which the groups formed are over for every member.
     */
    private static void waitForQuietListeners(List<Group> groups) throws Exception {
        long[] quietSince = {System.currentTimeMillis()};
        int[] lastCount = {-1};
        TestUtils.waitForCondition(() -> {
            pollAll(groups);
            int count = groups.stream().flatMap(group -> group.members.stream()).mapToInt(member -> member.events.size()).sum();
            if (count != lastCount[0]) {
                lastCount[0] = count;
                quietSince[0] = System.currentTimeMillis();
            }
            return System.currentTimeMillis() - quietSince[0] >= 5000;
        }, 90000, "The groups kept rebalancing");
    }

    private static void commitAll(List<Group> groups) throws Exception {
        for (Group group : groups) {
            for (Member member : group.members) {
                TestUtils.waitForCondition(() -> {
                    try {
                        member.consumer.commitSync(Duration.ofSeconds(10));
                        return true;
                    } catch (RetriableCommitFailedException | RebalanceInProgressException e) {
                        pollAll(groups);
                        return false;
                    }
                }, 30000, "Commit did not succeed for " + member.name);
            }
        }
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

    private static void produce(Producer<String, String> producer, String phase, Collection<Integer> partitions, int perPartition)
        throws Exception {
        produce(producer, TOPIC, phase, partitions, perPartition);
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

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(600)
    public void subscribedGroupsFollowDrainRemovalAndRecreation(ClusterInstance cluster) throws Exception {
        List<Group> groups = new ArrayList<>();
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = stringProducer(cluster, Map.of());
             Producer<String, String> blocker = stringProducer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "consumer-lifecycle-blocker"))) {
            createTopic(admin, 4, 0);
            produce(producer, "active", List.of(0, 1, 2, 3), 3);
            groups.addAll(groups(cluster));
            waitForGroups(groups, ALL, values("active", List.of(0, 1, 2, 3), 3), "active");
            commitAll(groups);
            // A member can learn of the last rebalance of its group a moment after the other members have.
            waitForQuietListeners(groups);
            Map<Member, Set<TopicPartition>> ownedBeforeDeletion = new HashMap<>();
            Map<Member, Integer> eventsBeforeDeletion = new HashMap<>();
            groups.forEach(group -> group.members.forEach(member -> {
                ownedBeforeDeletion.put(member, new HashSet<>(member.consumer.assignment()));
                eventsBeforeDeletion.put(member, member.events.size());
            }));

            // An unresolved transaction in the tail keeps both deleted partitions draining while they are examined.
            blocker.initTransactions();
            blocker.beginTransaction();
            blocker.send(new ProducerRecord<>(TOPIC, 3, "key", "draining-3-0")).get(20, TimeUnit.SECONDS);
            admin.deletePartitions(Map.of(TOPIC, PartitionsToDelete.decreaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, 3);
            waitForGroups(groups, ALL, Set.of("draining-3-0"), "draining");
            verifyDrainingChangesNothing(groups, eventsBeforeDeletion);

            blocker.abortTransaction();
            waitForCount(admin, 2);
            produce(producer, "removed", List.of(0, 1), 3);
            groups.forEach(group -> group.members.forEach(member -> member.assignedSinceMark.clear()));
            waitForGroups(groups, RETAINED, values("removed", List.of(0, 1), 3), "removed");
            verifyRemovalReachedEveryMember(admin, groups, ownedBeforeDeletion);
            commitAll(groups);

            // The removed IDs come back, empty, and are written to. Every group reads all of the new records: in
            // partition 2 from its committed offset, which is where the partition starts again, and in
            // partition 3, for which it has no offset left, from the beginning.
            admin.createPartitions(Map.of(TOPIC, NewPartitions.increaseTo(4))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, 4);
            produce(producer, "recreated", List.of(2, 3), 6);
            waitForGroups(groups, ALL, values("recreated", List.of(2, 3), 6), "recreated");
            commitAll(groups);
            verifyRecreationReachedEveryGroup(admin, groups);
        } finally {
            groups.forEach(group -> group.members.forEach(member -> member.consumer.close(CloseOptions.timeout(Duration.ofSeconds(5)))));
        }
    }

    /**
     * Draining changes nothing for a consumer: no rebalance, the same assignment, and the tail stays readable,
     * can be looked up, and can have progress committed against it.
     */
    private static void verifyDrainingChangesNothing(List<Group> groups, Map<Member, Integer> eventsBeforeDeletion) throws Exception {
        long quietUntil = System.currentTimeMillis() + 8000;
        while (System.currentTimeMillis() < quietUntil) {
            pollAll(groups);
        }
        for (Group group : groups) {
            assertTrue(group.assignmentIsExactly(ALL), "Assignment changed while draining: " + group.describe());
            for (Member member : group.members) {
                assertEquals(eventsBeforeDeletion.get(member), member.events.size(),
                    "Entering the draining state must not rebalance " + group.describe());
                assertEquals(4, member.consumer.partitionsFor(TOPIC).size(), member.name);
                assertEquals(Map.of(TP3, 4L), member.consumer.endOffsets(Set.of(TP3)), member.name);
                assertEquals(Map.of(TP3, 0L), member.consumer.beginningOffsets(Set.of(TP3)), member.name);
                assertEquals(0L, member.consumer.offsetsForTimes(Map.of(TP3, 0L)).get(TP3).offset(), member.name);
            }
        }
        commitAll(groups);
        for (Group group : groups) {
            Map<TopicPartition, OffsetAndMetadata> committed = group.members.get(0).consumer.committed(ALL);
            assertEquals(4L, committed.get(TP3).offset(), "Offset committed while draining by " + group.id);
            assertEquals(3L, committed.get(TP2).offset(), "Offset committed while draining by " + group.id);
        }
    }

    /**
     * Every member that owned a removed partition was told so by its listener. The groups had read partition 2
     * to its end, three records, and committed that: this offset is kept. In partition 3 they had committed
     * offset 4, before the marker of the aborted transaction that ended the partition at offset 5: this offset
     * refers to removed data and is deleted. The offsets of the retained partitions are left alone.
     */
    private static void verifyRemovalReachedEveryMember(Admin admin, List<Group> groups,
                                                        Map<Member, Set<TopicPartition>> ownedBeforeDeletion) throws Exception {
        for (Group group : groups) {
            for (Member member : group.members) {
                Set<TopicPartition> ownedDeleted = new HashSet<>(ownedBeforeDeletion.get(member));
                ownedDeleted.retainAll(DELETED);
                assertTrue(member.revokedOrLost.containsAll(ownedDeleted),
                    "The listener was never told that " + ownedDeleted + " went away: " + group.describe());
                assertEquals(2, member.consumer.partitionsFor(TOPIC).size(), member.name);
            }
            TestUtils.waitForCondition(() -> {
                pollAll(groups);
                return admin.listConsumerGroupOffsets(group.id).partitionsToOffsetAndMetadata()
                    .get(20, TimeUnit.SECONDS).keySet().equals(Set.of(TP0, TP1, TP2));
            }, 60000, "Offsets of removed partitions were not cleaned for " + group.id);
            assertEquals(3L, admin.listConsumerGroupOffsets(group.id).partitionsToOffsetAndMetadata()
                .get(20, TimeUnit.SECONDS).get(TP2).offset(), "Offset at the end of removed partition 2 of " + group.id);
        }
    }

    private static void verifyRecreationReachedEveryGroup(Admin admin, List<Group> groups) throws Exception {
        for (Group group : groups) {
            Set<TopicPartition> assignedAgain = new HashSet<>();
            group.members.forEach(member -> assignedAgain.addAll(member.assignedSinceMark));
            assertTrue(assignedAgain.containsAll(DELETED),
                "The listeners were not told about the recreated partitions: " + group.describe());
            Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(group.id)
                .partitionsToOffsetAndMetadata().get(20, TimeUnit.SECONDS);
            // Partition 2 went on at offset 3 and partition 3 at offset 5, each with six new records.
            assertEquals(9L, committed.get(TP2).offset(), group.id);
            assertEquals(11L, committed.get(TP3).offset(), group.id);
        }
    }

    /**
     * How long a group may take to settle on the retained partitions after a removal. The rebalance timeout of
     * the members is five minutes, and the listeners give a commit fifteen seconds.
     */
    private static final long SETTLE_BOUND_MS = 30000L;

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(600)
    public void groupsThatCommitDuringRevocationFollowPartitionRemoval(ClusterInstance cluster) throws Exception {
        List<Group> groups = new ArrayList<>();
        try (Admin admin = cluster.admin(); Producer<String, String> producer = stringProducer(cluster, Map.of())) {
            createTopic(admin, 4, 0);
            produce(producer, "active", List.of(0, 1, 2, 3), 3);
            groups.addAll(committingGroups(cluster));
            waitForGroups(groups, ALL, values("active", List.of(0, 1, 2, 3), 3), "active");
            groups.forEach(group -> group.longestPollMs = 0);

            admin.deletePartitions(Map.of(TOPIC, PartitionsToDelete.decreaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, 2);
            produce(producer, "removed", List.of(0, 1), 3);
            Set<String> removedValues = values("removed", List.of(0, 1), 3);

            // Every group is given the same time, so that one group's trouble does not hide another's.
            long removedAt = System.currentTimeMillis();
            Map<String, Long> settledAfterMs = new HashMap<>();
            while (settledAfterMs.size() < groups.size() && System.currentTimeMillis() - removedAt < 2 * SETTLE_BOUND_MS) {
                pollAll(groups);
                for (Group group : groups) {
                    if (group.assignmentIsExactly(RETAINED) && group.values.containsAll(removedValues)) {
                        settledAfterMs.putIfAbsent(group.id, System.currentTimeMillis() - removedAt);
                    }
                }
            }

            StringBuilder report = new StringBuilder();
            boolean healthy = true;
            for (Group group : groups) {
                Long settled = settledAfterMs.get(group.id);
                boolean ok = settled != null && settled < SETTLE_BOUND_MS && group.pollFailures.isEmpty() && group.longestPollMs < 10000;
                healthy &= ok;
                report.append("\n  ").append(ok ? "ok      " : "TROUBLE ").append(group.id)
                    .append(settled == null ? ": never settled on the retained partitions" : ": settled after " + settled + " ms")
                    .append(", longest poll() " + group.longestPollMs + " ms")
                    .append(", poll() failures " + group.pollFailures)
                    .append(", ").append(group.describe());
            }
            assertTrue(healthy, "Removing partitions must not stall or fail a consumer that commits while they are revoked:" + report);
            // The measured times, for whoever reads the output of the test.
            System.out.println("Time to settle on the retained partitions after the removal, in ms: " + new TreeMap<>(settledAfterMs));

            // The members had read the removed partitions to their end. That position, whether it was committed
            // before the removal or while the partitions were revoked, is the final offset and is kept.
            for (Group group : groups) {
                TestUtils.waitForCondition(() -> {
                    pollAll(groups);
                    Map<TopicPartition, Long> committed = committed(admin, group.id);
                    return Long.valueOf(3L).equals(committed.get(TP2)) && Long.valueOf(3L).equals(committed.get(TP3));
                }, 60000, () -> "The final offsets of the removed partitions are not committed for " + group.id + ": " +
                    committedQuietly(admin, group.id));
                if (group.id.contains("commit-when-revoked")) {
                    Set<TopicPartition> committedByListeners = new HashSet<>();
                    group.members.forEach(member -> committedByListeners.addAll(member.committedWhenRevoked));
                    assertTrue(committedByListeners.containsAll(DELETED),
                        "The listeners of " + group.id + " must have committed the removed partitions: " + group.describe());
                }
            }
        } finally {
            closeQuietly(groups);
        }
    }

    private static void closeQuietly(List<Group> groups) {
        groups.forEach(group -> group.members.forEach(member -> {
            try {
                member.consumer.close(CloseOptions.timeout(Duration.ofSeconds(5)));
            } catch (RuntimeException e) {
                // Closing revokes the remaining partitions, and must not hide what the test found.
            }
        }));
    }

    private static Map<TopicPartition, Long> committed(Admin admin, String groupId) throws Exception {
        Map<TopicPartition, Long> offsets = new HashMap<>();
        admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get(20, TimeUnit.SECONDS)
            .forEach((partition, offset) -> {
                if (offset != null) {
                    offsets.put(partition, offset.offset());
                }
            });
        return offsets;
    }

    private static String committedQuietly(Admin admin, String groupId) {
        try {
            return committed(admin, groupId).toString();
        } catch (Exception e) {
            return e.toString();
        }
    }

    private static void waitForCommitted(Admin admin, String groupId, Map<TopicPartition, Long> expected, String when)
        throws Exception {
        TestUtils.waitForCondition(() -> committed(admin, groupId).equals(expected), 60000,
            () -> "Expected the offsets " + expected + " for " + groupId + " " + when + " but found " + committedQuietly(admin, groupId));
    }

    private static final String MARKER_TOPIC = "consumer-cleanup-marker";
    private static final TopicPartition MARKER = new TopicPartition(MARKER_TOPIC, 1);

    /**
     * Create a second topic and remove its partition 1 after one record. Offset 0 of that partition lies inside
     * removed data from then on, which {@link #awaitCleanupCycle(Admin)} uses.
     */
    private static void createCleanupMarker(Admin admin, Producer<String, String> producer) throws Exception {
        admin.createTopics(List.of(new NewTopic(MARKER_TOPIC, 2, (short) 1).configs(Map.of(
            TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0",
            TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0")))).all().get(20, TimeUnit.SECONDS);
        producer.send(new ProducerRecord<>(MARKER_TOPIC, 1, "key", "marker")).get(20, TimeUnit.SECONDS);
        admin.deletePartitions(Map.of(MARKER_TOPIC, PartitionsToDelete.decreaseTo(1))).all().get(20, TimeUnit.SECONDS);
        TestUtils.waitForCondition(() -> admin.describeTopics(List.of(MARKER_TOPIC)).allTopicNames().get(20, TimeUnit.SECONDS)
            .get(MARKER_TOPIC).partitions().size() == 1, 90000, "The marker partition was not removed");
    }

    /**
     * Wait until the group coordinator has run its periodic cleanup once more: an offset inside removed data
     * that is committed now is accepted, and it is gone when the cleanup has run.
     */
    private static void awaitCleanupCycle(Admin admin) throws Exception {
        String groupId = "consumer-cleanup-marker-group";
        admin.alterConsumerGroupOffsets(groupId, Map.of(MARKER, new OffsetAndMetadata(0L))).all().get(20, TimeUnit.SECONDS);
        TestUtils.waitForCondition(() -> !committed(admin, groupId).containsKey(MARKER), 60000,
            "The periodic cleanup of the offsets of removed partitions did not run");
    }

    /**
     * Single-member groups that commit only from their rebalance listener, one of each kind for each reset policy.
     */
    private static List<Group> listenerCommitGroups(ClusterInstance cluster) {
        List<Group> groups = new ArrayList<>();
        for (String reset : List.of("earliest", "latest")) {
            groups.add(group(cluster, "classic-range-commit-when-revoked-" + reset, 1, Map.of(
                ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic",
                ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 15000,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, reset,
                ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, RangeAssignor.class.getName()), TOPIC));
            groups.add(group(cluster, "classic-cooperative-commit-when-revoked-" + reset, 1, Map.of(
                ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic",
                ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 15000,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, reset,
                ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, CooperativeStickyAssignor.class.getName()), TOPIC));
            groups.add(group(cluster, "consumer-commit-when-revoked-" + reset, 1, Map.of(
                ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer",
                ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 15000,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, reset), TOPIC));
        }
        groups.forEach(group -> group.tolerant = true);
        return groups;
    }

    /**
     * Let the groups join an empty topic and find their positions, and then write to it, so that the groups
     * with the reset policy latest read the records as well.
     */
    private static void joinAndReadActive(List<Group> groups, Producer<String, String> producer) throws Exception {
        waitForGroups(groups, ALL, Set.of(), "joining");
        for (Group group : groups) {
            for (Member member : group.members) {
                for (TopicPartition partition : ALL) {
                    assertEquals(0L, member.consumer.position(partition), member.name);
                }
            }
        }
        produce(producer, "active", List.of(0, 1, 2, 3), 3);
        waitForGroups(groups, ALL, values("active", List.of(0, 1, 2, 3), 3), "active");
    }

    private static void assertRevocationCommitted(List<Group> groups) {
        for (Group group : groups) {
            assertEquals(List.of(), group.pollFailures, "poll() must not fail when partitions are removed: " + group.describe());
            Member member = group.members.get(0);
            assertTrue(member.committedWhenRevoked.containsAll(DELETED),
                "The listener must have committed the positions of the removed partitions: " + group.describe());
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, serverProperties = {
        @ClusterConfigProperty(key = "offsets.retention.check.interval.ms", value = "1000")
    })
    @Timeout(600)
    public void positionAtTheEndCommittedDuringRevocationIsKeptAndResumedAfterRecreation(ClusterInstance cluster) throws Exception {
        List<Group> groups = new ArrayList<>();
        try (Admin admin = cluster.admin(); Producer<String, String> producer = stringProducer(cluster, Map.of())) {
            createTopic(admin, 4, 0);
            createCleanupMarker(admin, producer);
            groups.addAll(listenerCommitGroups(cluster));
            joinAndReadActive(groups, producer);
            // The groups have read every partition to its end, and have committed nothing so far.
            for (Group group : groups) {
                assertEquals(Map.of(), committed(admin, group.id), group.id);
            }

            admin.deletePartitions(Map.of(TOPIC, PartitionsToDelete.decreaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, 2);
            produce(producer, "removed", List.of(0, 1), 3);
            long removedAt = System.currentTimeMillis();
            waitForGroups(groups, RETAINED, values("removed", List.of(0, 1), 3), "removed");
            assertTrue(System.currentTimeMillis() - removedAt < SETTLE_BOUND_MS, "The groups took too long to settle");
            assertRevocationCommitted(groups);

            // The positions were committed after the partitions had been removed. They are the final offsets of
            // the partitions, so they are accepted and the cleanup leaves them alone.
            awaitCleanupCycle(admin);
            for (Group group : groups) {
                Map<TopicPartition, Long> committed = committed(admin, group.id);
                assertEquals(3L, committed.get(TP2), group.id + " " + committed);
                assertEquals(3L, committed.get(TP3), group.id + " " + committed);
            }
            closeQuietly(groups);
            groups.clear();

            // The partitions are created again and written to while the groups are away. Each group resumes with
            // the first new record, also with the reset policy latest, which would otherwise start behind them.
            admin.createPartitions(Map.of(TOPIC, NewPartitions.increaseTo(4))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, 4);
            produce(producer, "recreated", List.of(2, 3), 4);
            groups.addAll(listenerCommitGroups(cluster));
            waitForGroups(groups, ALL, values("recreated", List.of(2, 3), 4), "recreated");
            for (Group group : groups) {
                assertEquals(3L, group.offsets.get("recreated-2-0"), group.id);
                assertEquals(3L, group.offsets.get("recreated-3-0"), group.id);
                assertEquals(6L, group.offsets.get("recreated-3-3"), group.id);
            }
        } finally {
            closeQuietly(groups);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, serverProperties = {
        @ClusterConfigProperty(key = "offsets.retention.check.interval.ms", value = "1000")
    })
    @Timeout(600)
    public void positionBehindCommittedDuringRevocationIsCleanedAndResetAfterRecreation(ClusterInstance cluster) throws Exception {
        List<Group> groups = new ArrayList<>();
        try (Admin admin = cluster.admin(); Producer<String, String> producer = stringProducer(cluster, Map.of())) {
            createTopic(admin, 4, 0);
            groups.addAll(listenerCommitGroups(cluster));
            joinAndReadActive(groups, producer);
            // The members stop reading the tail, which is then written to: each group is two records behind
            // in both partitions when they are removed.
            groups.forEach(group -> group.members.forEach(member -> member.consumer.pause(DELETED)));
            produce(producer, "unread", List.of(2, 3), 2);

            admin.deletePartitions(Map.of(TOPIC, PartitionsToDelete.decreaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, 2);
            produce(producer, "removed", List.of(0, 1), 3);
            long removedAt = System.currentTimeMillis();
            waitForGroups(groups, RETAINED, values("removed", List.of(0, 1), 3), "removed");
            assertTrue(System.currentTimeMillis() - removedAt < SETTLE_BOUND_MS, "The groups took too long to settle");
            assertRevocationCommitted(groups);

            // The commit of offset 3 in partitions that ended at offset 5 was accepted, so the members were not
            // held up. It refers to removed data, and the periodic cleanup of the coordinator deletes it.
            for (Group group : groups) {
                assertTrue(group.values.stream().noneMatch(value -> value.startsWith("unread-")), group.id + " read " + group.values);
                TestUtils.waitForCondition(() -> {
                    pollAll(groups);
                    Map<TopicPartition, Long> committed = committed(admin, group.id);
                    return !committed.containsKey(TP2) && !committed.containsKey(TP3);
                }, 60000, () -> "The offsets inside the removed data were not cleaned up for " + group.id + ": " +
                    committedQuietly(admin, group.id));
            }
            closeQuietly(groups);
            groups.clear();

            // The partitions are created again and written to while the groups are away. A group has no offset
            // for them any more and follows its reset policy: from the start of the partitions, or from their end.
            admin.createPartitions(Map.of(TOPIC, NewPartitions.increaseTo(4))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, 4);
            produce(producer, "recreated", List.of(2, 3), 4);
            Set<String> recreatedValues = values("recreated", List.of(2, 3), 4);
            groups.addAll(listenerCommitGroups(cluster));
            TestUtils.waitForCondition(() -> {
                pollAll(groups);
                for (Group group : groups) {
                    if (!group.assignmentIsExactly(ALL)) {
                        return false;
                    }
                    Consumer<String, String> consumer = group.members.get(0).consumer;
                    boolean done = group.id.endsWith("-latest") ?
                        consumer.position(TP2) == 9L && consumer.position(TP3) == 9L : group.values.containsAll(recreatedValues);
                    if (!done) {
                        return false;
                    }
                }
                return true;
            }, 90000, () -> "The groups did not follow their reset policy: " +
                groups.stream().map(group -> group.describe() + " read " + new TreeSet<>(group.values)).toList());
            for (Group group : groups) {
                if (group.id.endsWith("-latest")) {
                    assertTrue(group.values.stream().noneMatch(value -> value.startsWith("recreated-")), group.id + " read " + group.values);
                } else {
                    assertEquals(5L, group.offsets.get("recreated-2-0"), group.id);
                    assertEquals(5L, group.offsets.get("recreated-3-0"), group.id);
                }
            }
            // Every group reads what is written from now on.
            produce(producer, "late", List.of(2, 3), 1);
            waitForGroups(groups, ALL, values("late", List.of(2, 3), 1), "reading the recreated partitions");
            for (Group group : groups) {
                assertEquals(9L, group.offsets.get("late-2-0"), group.id);
                assertEquals(List.of(), group.pollFailures, group.id);
            }
        } finally {
            closeQuietly(groups);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(600)
    public void consumerProtocolGroupWithAutoCommitFollowsPartitionRemoval(ClusterInstance cluster) throws Exception {
        List<Group> groups = new ArrayList<>();
        try (Admin admin = cluster.admin(); Producer<String, String> producer = stringProducer(cluster, Map.of())) {
            createTopic(admin, 4, 0);
            produce(producer, "active", List.of(0, 1, 2, 3), 3);
            Group group = group(cluster, "consumer-auto-commit-alone", 2, Map.of(
                ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true,
                ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 500), TOPIC);
            group.tolerant = true;
            groups.add(group);
            waitForGroups(groups, ALL, values("active", List.of(0, 1, 2, 3), 3), "active");
            // The group has read every partition to its end, and its positions are committed automatically.
            TestUtils.waitForCondition(() -> {
                pollAll(groups);
                Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(group.id)
                    .partitionsToOffsetAndMetadata().get(20, TimeUnit.SECONDS);
                return committed.keySet().equals(ALL) && committed.values().stream().allMatch(offset -> offset.offset() == 3L);
            }, 60000, "The positions of the group were not committed");

            admin.deletePartitions(Map.of(TOPIC, PartitionsToDelete.decreaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, 2);
            produce(producer, "removed", List.of(0, 1), 3);
            // The members give up the removed partitions and go on with the others. The commit that precedes
            // the revocation names the removed partitions at their final offset, and is accepted.
            waitForGroups(groups, RETAINED, values("removed", List.of(0, 1), 3), "removed");
            assertEquals(List.of(), group.pollFailures, "poll() must not fail when partitions are removed");

            // The offsets at the end of the removed partitions are kept, and the others keep advancing.
            TestUtils.waitForCondition(() -> {
                pollAll(groups);
                Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(group.id)
                    .partitionsToOffsetAndMetadata().get(20, TimeUnit.SECONDS);
                return committed.keySet().equals(ALL) && committed.get(TP0).offset() == 6L && committed.get(TP1).offset() == 6L &&
                    committed.get(TP2).offset() == 3L && committed.get(TP3).offset() == 3L;
            }, 60000, "Unexpected committed offsets after the removal");
            assertEquals(List.of(), group.pollFailures);
        } finally {
            groups.forEach(each -> each.members.forEach(member -> member.consumer.close(CloseOptions.timeout(Duration.ofSeconds(5)))));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(600)
    public void membersWithDifferentSubscriptionsRebalanceAfterRemoval(ClusterInstance cluster) throws Exception {
        String other = "consumer-other";
        Set<TopicPartition> otherPartitions = Set.of(new TopicPartition(other, 0), new TopicPartition(other, 1));
        List<Group> groups = new ArrayList<>();
        try (Admin admin = cluster.admin(); Producer<String, String> producer = stringProducer(cluster, Map.of())) {
            createTopic(admin, 4, 0);
            admin.createTopics(List.of(new NewTopic(other, 2, (short) 1))).all().get(20, TimeUnit.SECONDS);
            produce(producer, "active", List.of(0, 1, 2, 3), 3);
            produce(producer, other, "other-active", List.of(0, 1), 3);

            // In every group, the first member reads one topic and the second reads both.
            List<List<String>> subscriptions = List.of(List.of(TOPIC), List.of(TOPIC, other));
            Map<String, Map<String, Object>> configs = new LinkedHashMap<>();
            configs.put("classic-sticky-mixed", Map.of(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic",
                ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, StickyAssignor.class.getName()));
            configs.put("classic-cooperative-sticky-mixed", Map.of(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic",
                ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, CooperativeStickyAssignor.class.getName()));
            configs.put("classic-range-mixed", Map.of(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic",
                ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, RangeAssignor.class.getName()));
            configs.put("classic-round-robin-mixed", Map.of(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic",
                ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, RoundRobinAssignor.class.getName()));
            configs.put("consumer-uniform-mixed", Map.of(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer",
                ConsumerConfig.GROUP_REMOTE_ASSIGNOR_CONFIG, "uniform"));
            configs.put("consumer-range-mixed", Map.of(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer",
                ConsumerConfig.GROUP_REMOTE_ASSIGNOR_CONFIG, "range"));
            // The leader of a classic group has to fetch the metadata of the topics that only other members
            // subscribe to before each assignment. With the short metadata age that the other tests of this class
            // use, a periodic refresh that is requested just before can stand in for that fetch, the assignment
            // misses the other topic, and the group rebalances again, over and over. That is how the classic
            // consumer behaves with or without partition deletion, so these members refresh less often. They
            // still learn of a removal at once, from the first fetch of a removed partition.
            configs.forEach((id, config) -> {
                Map<String, Object> memberConfig = new HashMap<>(config);
                memberConfig.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, 10000);
                groups.add(group(cluster, id, 2, memberConfig, subscriptions));
            });

            Set<TopicPartition> everything = new HashSet<>(ALL);
            everything.addAll(otherPartitions);
            Set<String> activeValues = values("active", List.of(0, 1, 2, 3), 3);
            activeValues.addAll(values("other-active", List.of(0, 1), 3));
            waitForGroups(groups, everything, activeValues, "active");
            commitAll(groups);

            admin.deletePartitions(Map.of(TOPIC, PartitionsToDelete.decreaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, 2);
            produce(producer, "removed", List.of(0, 1), 3);
            produce(producer, other, "other-removed", List.of(0, 1), 3);
            Set<TopicPartition> remaining = new HashSet<>(RETAINED);
            remaining.addAll(otherPartitions);
            Set<String> removedValues = values("removed", List.of(0, 1), 3);
            removedValues.addAll(values("other-removed", List.of(0, 1), 3));
            waitForGroups(groups, remaining, removedValues, "removed");
            for (Group group : groups) {
                assertTrue(RETAINED.containsAll(group.members.get(0).consumer.assignment()),
                    "A member was given partitions of a topic that it did not subscribe to: " + group.describe());
            }
        } finally {
            groups.forEach(group -> group.members.forEach(member -> member.consumer.close(CloseOptions.timeout(Duration.ofSeconds(5)))));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, brokers = 3, serverProperties = {
        @ClusterConfigProperty(key = "offsets.topic.replication.factor", value = "3")
    })
    @Timeout(600)
    public void consumersFinishADrainingPartitionAfterItsLeaderFails(ClusterInstance cluster) throws Exception {
        Set<TopicPartition> partitions = Set.of(TP0, TP1);
        List<Group> groups = new ArrayList<>();
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = stringProducer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
            createTopic(admin, 2, 3, 600000);
            produce(producer, "tail", List.of(1), 60);
            admin.deletePartitions(Map.of(TOPIC, PartitionsToDelete.decreaseTo(1))).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, 1);

            // The consumers read the draining partition a few records at a time.
            for (String protocol : List.of("classic", "consumer")) {
                groups.add(group(cluster, protocol + "-leader-failure", 1, Map.of(
                    ConsumerConfig.GROUP_PROTOCOL_CONFIG, protocol, ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 3), TOPIC));
            }
            TestUtils.waitForCondition(() -> {
                pollAll(groups);
                return groups.stream().allMatch(group -> group.assignmentIsExactly(partitions) && group.values.size() >= 9);
            }, 60000, "The consumers must start reading the draining partition");
            assertTrue(groups.stream().allMatch(group -> group.values.size() < 60), "The consumers finished before the failure");

            int failedLeader = describe(admin).partitions().get(1).leader().id();
            cluster.shutdownBroker(failedLeader);
            // They carry on from the replica that takes over, and the partition is still only draining.
            waitForGroups(groups, partitions, values("tail", List.of(1), 60), "draining after its leader failed");
            commitAll(groups);
            TopicDescription description = describe(admin);
            assertTrue(description.partitions().get(1).isDraining());
            assertTrue(description.partitions().get(1).leader().id() != failedLeader);
            for (Group group : groups) {
                assertEquals(60L, admin.listConsumerGroupOffsets(group.id).partitionsToOffsetAndMetadata()
                    .get(20, TimeUnit.SECONDS).get(TP1).offset(), group.id);
                assertTrue(group.members.get(0).revokedOrLost.isEmpty(), "The failure must not cost the consumer its partitions: " +
                    group.describe());
            }
        } finally {
            groups.forEach(group -> group.members.forEach(member -> member.consumer.close(CloseOptions.timeout(Duration.ofSeconds(5)))));
        }
    }

    /**
     * Manually assigned consumers, and what each has read.
     */
    private static final class ManualConsumers {
        final Map<String, Consumer<String, String>> consumers = new LinkedHashMap<>();
        final Map<String, Set<String>> values = new HashMap<>();
        // The first offset that each consumer was given from each recreated partition.
        final Map<String, Map<TopicPartition, Long>> firstRecreatedOffset = new HashMap<>();

        void add(String name, Consumer<String, String> consumer) {
            consumer.assign(ALL);
            consumer.seekToBeginning(ALL);
            consumers.put(name, consumer);
            values.put(name, new HashSet<>());
            firstRecreatedOffset.put(name, new HashMap<>());
        }

        /**
         * Poll every consumer once. An invalid position is handled the way an application with that reset
         * policy would handle it, and only a consumer without a reset policy may be shown one.
         */
        void poll() {
            consumers.forEach((name, consumer) -> {
                try {
                    consumer.poll(Duration.ofMillis(20)).forEach(record -> {
                        values.get(name).add(record.value());
                        if (record.value().startsWith("recreated-")) {
                            firstRecreatedOffset.get(name).putIfAbsent(
                                new TopicPartition(record.topic(), record.partition()), record.offset());
                        }
                    });
                } catch (InvalidOffsetException e) {
                    assertTrue(name.endsWith("-none"), "Only a consumer without a reset policy may see " + e + " but " + name + " did");
                    assertEquals(Set.of(TP3), e.partitions(), "Unexpected invalid offsets");
                    consumer.seekToBeginning(e.partitions());
                }
            });
        }

        void waitFor(Set<String> expected, String phase) throws Exception {
            TestUtils.waitForCondition(() -> {
                poll();
                return consumers.keySet().stream().allMatch(name -> values.get(name).containsAll(expected));
            }, 90000, () -> {
                StringBuilder message = new StringBuilder("Consumers that did not read everything while " + phase + ":");
                consumers.keySet().forEach(name -> {
                    Set<String> missing = new TreeSet<>(expected);
                    missing.removeAll(values.get(name));
                    if (!missing.isEmpty()) {
                        message.append("\n  ").append(name).append(" missing ").append(missing);
                    }
                });
                return message.toString();
            });
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(600)
    public void manuallyAssignedConsumersAcrossDrainRemovalAndRecreation(ClusterInstance cluster) throws Exception {
        ManualConsumers manual = new ManualConsumers();
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = stringProducer(cluster, Map.of());
             Producer<String, String> blocker = stringProducer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "consumer-manual-blocker"))) {
            createTopic(admin, 4, 0);
            produce(producer, "active", List.of(0, 1, 2, 3), 3);
            for (String protocol : List.of("classic", "consumer")) {
                manual.add(protocol + "-earliest", stringConsumer(cluster, Map.of(
                    ConsumerConfig.GROUP_PROTOCOL_CONFIG, protocol)));
                manual.add(protocol + "-none", stringConsumer(cluster, Map.of(
                    ConsumerConfig.GROUP_PROTOCOL_CONFIG, protocol, ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none")));
                manual.add(protocol + "-with-group", stringConsumer(cluster, Map.of(
                    ConsumerConfig.GROUP_PROTOCOL_CONFIG, protocol, ConsumerConfig.GROUP_ID_CONFIG, "consumer-manual-" + protocol)));
            }
            manual.waitFor(values("active", List.of(0, 1, 2, 3), 3), "active");

            blocker.initTransactions();
            blocker.beginTransaction();
            blocker.send(new ProducerRecord<>(TOPIC, 3, "key", "draining-3-0")).get(20, TimeUnit.SECONDS);
            admin.deletePartitions(Map.of(TOPIC, PartitionsToDelete.decreaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, 3);
            manual.waitFor(Set.of("draining-3-0"), "draining");
            verifyDrainingPartitionIsFullyUsable(admin, manual);

            blocker.abortTransaction();
            waitForCount(admin, 2);
            produce(producer, "removed", List.of(0, 1), 3);
            // The assignment still names the removed partitions. That must not stop the others from being read,
            // and it must not make poll() fail.
            manual.waitFor(values("removed", List.of(0, 1), 3), "removed");
            verifyRemovalIsVisibleToTheApplication(manual);
            verifyLateCommitDoesNotLinger(admin, manual);

            // The removed IDs come back, empty, and are written to. The consumers are positioned at the end of
            // partition 2, which is where it starts again, and go on from there. In partition 3 they are
            // positioned before the marker that ended it, which is out of range now.
            admin.createPartitions(Map.of(TOPIC, NewPartitions.increaseTo(4))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, 4);
            produce(producer, "recreated", List.of(2, 3), 6);
            manual.waitFor(values("recreated", List.of(2, 3), 6), "recreated");
            verifyRecreatedPartitionsWereReadFromTheirBeginning(manual);
            assertFalse(admin.listConsumerGroupOffsets("consumer-manual-classic").partitionsToOffsetAndMetadata()
                .get(20, TimeUnit.SECONDS).containsKey(TP3));
        } finally {
            manual.consumers.values().forEach(consumer -> consumer.close(CloseOptions.timeout(Duration.ofSeconds(5))));
        }
    }

    /**
     * Positions, offset lookups, seeking, pausing, resuming and committing work on a draining partition as on
     * any other.
     */
    private static void verifyDrainingPartitionIsFullyUsable(Admin admin, ManualConsumers manual) throws Exception {
        for (Map.Entry<String, Consumer<String, String>> entry : manual.consumers.entrySet()) {
            Consumer<String, String> consumer = entry.getValue();
            assertEquals(4L, consumer.position(TP3), entry.getKey());
            assertEquals(Map.of(TP3, 4L), consumer.endOffsets(Set.of(TP3)), entry.getKey());
            assertEquals(4, consumer.partitionsFor(TOPIC).size(), entry.getKey());
            consumer.pause(Set.of(TP3));
            consumer.seek(TP3, 1L);
            consumer.resume(Set.of(TP3));
            assertEquals(1L, consumer.position(TP3), entry.getKey());
        }
        manual.values.values().forEach(Set::clear);
        manual.waitFor(Set.of("active-3-1", "active-3-2", "draining-3-0"), "re-reading a draining partition");
        for (String protocol : List.of("classic", "consumer")) {
            manual.consumers.get(protocol + "-with-group").commitSync(Map.of(TP3, new OffsetAndMetadata(4L)));
            assertEquals(4L, admin.listConsumerGroupOffsets("consumer-manual-" + protocol).partitionsToOffsetAndMetadata()
                .get(20, TimeUnit.SECONDS).get(TP3).offset());
        }
    }

    /**
     * The assignment is the application's to change, so it still names the removed partitions. The application
     * can tell that they are gone: the topic lists fewer partitions and their offsets can no longer be looked up.
     */
    private static void verifyRemovalIsVisibleToTheApplication(ManualConsumers manual) throws Exception {
        for (Map.Entry<String, Consumer<String, String>> entry : manual.consumers.entrySet()) {
            Consumer<String, String> consumer = entry.getValue();
            assertEquals(ALL, consumer.assignment(), entry.getKey());
            TestUtils.waitForCondition(() -> consumer.partitionsFor(TOPIC).size() == 2, 30000,
                entry.getKey() + " must be able to see that the partitions are gone");
            assertThrows(TimeoutException.class, () -> consumer.endOffsets(Set.of(TP3), Duration.ofSeconds(3)), entry.getKey());
        }
    }

    /**
     * A commit that arrives for a removed partition with an offset above the one at which it ended is refused
     * and leaves no offset behind. The offset that was committed while the partition was draining, which was
     * not its final offset, is cleaned up.
     */
    private static void verifyLateCommitDoesNotLinger(Admin admin, ManualConsumers manual) throws Exception {
        for (String protocol : List.of("classic", "consumer")) {
            String groupId = "consumer-manual-" + protocol;
            assertThrows(KafkaException.class, () -> manual.consumers.get(protocol + "-with-group")
                .commitSync(Map.of(TP3, new OffsetAndMetadata(99L)), Duration.ofSeconds(10)),
                "The coordinator must refuse an offset above the final offset of a removed partition from " + groupId);
            TestUtils.waitForCondition(() -> {
                manual.poll();
                return !admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata()
                    .get(20, TimeUnit.SECONDS).containsKey(TP3);
            }, 60000, "A late commit for a removed partition lingered in " + groupId);
            // Asking the consumer itself gives no offset either, whether it answers or gives up.
            try {
                Map<TopicPartition, OffsetAndMetadata> committed = manual.consumers.get(protocol + "-with-group")
                    .committed(Set.of(TP3), Duration.ofSeconds(5));
                assertNull(committed.get(TP3), "committed() returned an offset for a removed partition to " + groupId);
            } catch (TimeoutException | UnknownTopicOrPartitionException e) {
                // The lookup is allowed to fail for a partition that does not exist.
            }
        }
    }

    /**
     * Partition 2 ended at offset 3 and partition 3 at offset 5. Each starts again at that offset.
     */
    private static void verifyRecreatedPartitionsWereReadFromTheirBeginning(ManualConsumers manual) {
        for (Map.Entry<String, Consumer<String, String>> entry : manual.consumers.entrySet()) {
            String name = entry.getKey();
            assertEquals(3L, manual.firstRecreatedOffset.get(name).get(TP2), name + " skipped the beginning of recreated partition 2");
            assertEquals(5L, manual.firstRecreatedOffset.get(name).get(TP3), name + " skipped the beginning of recreated partition 3");
            assertEquals(9L, entry.getValue().position(TP2), name);
            assertEquals(Map.of(TP2, 3L, TP3, 5L), entry.getValue().beginningOffsets(DELETED), name);
            assertEquals(Map.of(TP2, 9L, TP3, 11L), entry.getValue().endOffsets(DELETED), name);
            assertNotNull(entry.getValue().offsetsForTimes(Map.of(TP2, 0L)).get(TP2), name);
        }
    }


    /**
     * Commit asynchronously and return what the callback was given: null if the commit was accepted.
     */
    private static Exception commitAsync(Consumer<String, String> consumer, TopicPartition partition, long offset) throws Exception {
        List<Exception> results = new ArrayList<>();
        consumer.commitAsync(Map.of(partition, new OffsetAndMetadata(offset)), (offsets, exception) -> results.add(exception));
        TestUtils.waitForCondition(() -> {
            consumer.poll(Duration.ofMillis(100));
            return !results.isEmpty();
        }, 60000, "The asynchronous commit of offset " + offset + " for " + partition + " was never answered");
        return results.get(0);
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, serverProperties = {
        @ClusterConfigProperty(key = "offsets.retention.check.interval.ms", value = "1000")
    })
    @Timeout(600)
    public void commitsForARemovedPartitionAreAcceptedUpToItsFinalOffset(ClusterInstance cluster) throws Exception {
        Map<String, Consumer<String, String>> consumers = new LinkedHashMap<>();
        try (Admin admin = cluster.admin(); Producer<String, String> producer = stringProducer(cluster, Map.of())) {
            createTopic(admin, 4, 0);
            createCleanupMarker(admin, producer);
            // Every partition ends at offset 3.
            produce(producer, "active", List.of(0, 1, 2, 3), 3);
            for (String protocol : List.of("classic", "consumer")) {
                Consumer<String, String> consumer = stringConsumer(cluster, Map.of(
                    ConsumerConfig.GROUP_PROTOCOL_CONFIG, protocol, ConsumerConfig.GROUP_ID_CONFIG, "consumer-commit-" + protocol));
                consumer.assign(ALL);
                // The group is at the end of partition 3 and one record behind in partition 2.
                consumer.commitSync(Map.of(TP0, new OffsetAndMetadata(3L), TP2, new OffsetAndMetadata(2L), TP3, new OffsetAndMetadata(3L)));
                consumers.put("consumer-commit-" + protocol, consumer);
            }

            admin.deletePartitions(Map.of(TOPIC, PartitionsToDelete.decreaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, 2);
            for (Map.Entry<String, Consumer<String, String>> entry : consumers.entrySet()) {
                verifyCommitRuleForRemovedPartitions(admin, entry.getKey(), entry.getValue());
            }
            String adminGroup = "consumer-commit-admin";
            verifyCommitRuleThroughAdmin(admin, adminGroup);
            verifyOffsetDeleteAndUnknownIds(admin, consumers, adminGroup);
            verifyCommitsOnceTheIdsExistAgain(admin, consumers, adminGroup);
        } finally {
            consumers.values().forEach(consumer -> consumer.close(CloseOptions.timeout(Duration.ofSeconds(5))));
        }
    }

    /**
     * Partitions 2 and 3 are removed and ended at offset 3. The group had committed offset 2 for partition 2 and
     * offset 3 for partition 3.
     */
    private static void verifyCommitRuleForRemovedPartitions(Admin admin, String groupId, Consumer<String, String> consumer)
        throws Exception {
        // The offset at the end of partition 3 is kept. The one inside the data of partition 2 is deleted.
        waitForCommitted(admin, groupId, Map.of(TP0, 3L, TP3, 3L), "after the removal");

        // An offset below the final offset is taken like any other, so that a consumer that records its
        // position while it gives the partition up is not held up. It refers to removed data and is
        // deleted by the next cleanup.
        consumer.commitSync(Map.of(TP2, new OffsetAndMetadata(1L)), Duration.ofSeconds(20));
        waitForCommitted(admin, groupId, Map.of(TP0, 3L, TP3, 3L), "after a commit inside the removed data");
        assertNull(commitAsync(consumer, TP2, 0L), "An asynchronous commit inside the removed data must be accepted");
        waitForCommitted(admin, groupId, Map.of(TP0, 3L, TP3, 3L), "after an asynchronous commit inside the removed data");
        // Committing such an offset over the kept one replaces it, and the cleanup then deletes it.
        consumer.commitSync(Map.of(TP3, new OffsetAndMetadata(2L)), Duration.ofSeconds(20));
        waitForCommitted(admin, groupId, Map.of(TP0, 3L), "after the kept offset was replaced");

        // The final offset is taken and kept, through any number of cleanups.
        consumer.commitSync(Map.of(TP2, new OffsetAndMetadata(3L)), Duration.ofSeconds(20));
        assertNull(commitAsync(consumer, TP3, 3L), "An asynchronous commit of the final offset must be accepted");
        waitForCommitted(admin, groupId, Map.of(TP0, 3L, TP2, 3L, TP3, 3L), "after commits of the final offset");
        awaitCleanupCycle(admin);
        awaitCleanupCycle(admin);
        assertEquals(Map.of(TP0, 3L, TP2, 3L, TP3, 3L), committed(admin, groupId), groupId);

        // An offset above the final offset can only belong to a partition that was created again. The
        // coordinator does not see one, so it refuses, and the consumer retries until it gives up.
        for (long beyond : List.of(4L, 50L)) {
            assertThrows(KafkaException.class, () -> consumer.commitSync(
                Map.of(TP2, new OffsetAndMetadata(beyond)), Duration.ofSeconds(5)),
                groupId + " committed offset " + beyond + " for a partition that ended at offset 3");
        }
        assertNotNull(commitAsync(consumer, TP3, 4L), "An asynchronous commit above the final offset must fail");
        // A commit for a partition that is left is taken as before, and nothing else changed.
        consumer.commitSync(Map.of(TP1, new OffsetAndMetadata(2L)), Duration.ofSeconds(20));
        assertEquals(Map.of(TP0, 3L, TP1, 2L, TP2, 3L, TP3, 3L), committed(admin, groupId), groupId);
    }

    private static void verifyCommitRuleThroughAdmin(Admin admin, String adminGroup) throws Exception {
        // The same rule applies to offsets that are set through the Admin client.
        admin.alterConsumerGroupOffsets(adminGroup, Map.of(TP0, new OffsetAndMetadata(1L), TP2, new OffsetAndMetadata(2L)))
            .all().get(20, TimeUnit.SECONDS);
        waitForCommitted(admin, adminGroup, Map.of(TP0, 1L), "after an offset inside the removed data was set");
        admin.alterConsumerGroupOffsets(adminGroup, Map.of(TP2, new OffsetAndMetadata(3L), TP3, new OffsetAndMetadata(3L)))
            .all().get(20, TimeUnit.SECONDS);
        awaitCleanupCycle(admin);
        assertEquals(Map.of(TP0, 1L, TP2, 3L, TP3, 3L), committed(admin, adminGroup));
        ExecutionException refused = assertThrows(ExecutionException.class, () -> admin.alterConsumerGroupOffsets(
            adminGroup, Map.of(TP2, new OffsetAndMetadata(4L))).all().get(40, TimeUnit.SECONDS));
        assertTrue(refused.getCause() instanceof UnknownTopicOrPartitionException || refused.getCause() instanceof TimeoutException,
            "Unexpected failure for an offset above the final offset: " + refused.getCause());
        assertEquals(Map.of(TP0, 1L, TP2, 3L, TP3, 3L), committed(admin, adminGroup));
    }

    private static void verifyOffsetDeleteAndUnknownIds(Admin admin, Map<String, Consumer<String, String>> consumers,
                                                        String adminGroup) throws Exception {
        // A kept offset of a removed partition can be deleted like any other offset of the group.
        admin.deleteConsumerGroupOffsets(adminGroup, Set.of(TP3)).all().get(20, TimeUnit.SECONDS);
        assertEquals(Map.of(TP0, 1L, TP2, 3L), committed(admin, adminGroup));
        String classicGroup = "consumer-commit-classic";
        admin.deleteConsumerGroupOffsets(classicGroup, Set.of(TP2)).all().get(20, TimeUnit.SECONDS);
        assertEquals(Map.of(TP0, 3L, TP1, 2L, TP3, 3L), committed(admin, classicGroup));
        admin.alterConsumerGroupOffsets(adminGroup, Map.of(TP3, new OffsetAndMetadata(3L))).all().get(20, TimeUnit.SECONDS);
        consumers.get(classicGroup).commitSync(Map.of(TP2, new OffsetAndMetadata(3L)), Duration.ofSeconds(20));

        // A partition ID that the topic never had is unknown, as before, whatever the offset is.
        TopicPartition neverAllocated = new TopicPartition(TOPIC, 7);
        for (Consumer<String, String> consumer : consumers.values()) {
            assertThrows(KafkaException.class, () -> consumer.commitSync(
                Map.of(neverAllocated, new OffsetAndMetadata(0L)), Duration.ofSeconds(5)));
            assertNotNull(commitAsync(consumer, neverAllocated, 0L), "A commit for an ID that the topic never had must fail");
        }
        ExecutionException unknown = assertThrows(ExecutionException.class, () -> admin.alterConsumerGroupOffsets(
            adminGroup, Map.of(neverAllocated, new OffsetAndMetadata(0L))).all().get(40, TimeUnit.SECONDS));
        assertTrue(unknown.getCause() instanceof UnknownTopicOrPartitionException, "Unexpected failure for an ID that the topic never had: " + unknown.getCause());
        unknown = assertThrows(ExecutionException.class, () -> admin.deleteConsumerGroupOffsets(
            adminGroup, Set.of(neverAllocated)).all().get(40, TimeUnit.SECONDS));
        assertTrue(unknown.getCause() instanceof UnknownTopicOrPartitionException, "Unexpected failure for an ID that the topic never had: " + unknown.getCause());
        assertEquals(Map.of(TP0, 1L, TP2, 3L, TP3, 3L), committed(admin, adminGroup));
        for (String groupId : consumers.keySet()) {
            assertEquals(Map.of(TP0, 3L, TP1, 2L, TP2, 3L, TP3, 3L), committed(admin, groupId), groupId);
        }
    }

    private static void verifyCommitsOnceTheIdsExistAgain(Admin admin, Map<String, Consumer<String, String>> consumers,
                                                          String adminGroup) throws Exception {
        // Once the IDs exist again, every offset is taken for them, and none of their offsets is cleaned up.
        admin.createPartitions(Map.of(TOPIC, NewPartitions.increaseTo(4))).all().get(20, TimeUnit.SECONDS);
        waitForCount(admin, 4);
        for (Map.Entry<String, Consumer<String, String>> entry : consumers.entrySet()) {
            TestUtils.waitForCondition(() -> {
                try {
                    entry.getValue().commitSync(Map.of(TP2, new OffsetAndMetadata(4L), TP3, new OffsetAndMetadata(1L)), Duration.ofSeconds(5));
                    return true;
                } catch (KafkaException e) {
                    return false;
                }
            }, 60000, "The commit of " + entry.getKey() + " for the recreated partitions was not accepted");
        }
        TestUtils.waitForCondition(() -> {
            try {
                admin.alterConsumerGroupOffsets(adminGroup, Map.of(TP2, new OffsetAndMetadata(50L))).all().get(20, TimeUnit.SECONDS);
                return true;
            } catch (ExecutionException e) {
                return false;
            }
        }, 60000, "The offset set through the Admin client for the recreated partition was not accepted");
        awaitCleanupCycle(admin);
        awaitCleanupCycle(admin);
        for (String groupId : consumers.keySet()) {
            assertEquals(Map.of(TP0, 3L, TP1, 2L, TP2, 4L, TP3, 1L), committed(admin, groupId), groupId);
        }
        assertEquals(Map.of(TP0, 1L, TP2, 50L, TP3, 3L), committed(admin, adminGroup));
    }

    private static Producer<String, String> stringProducer(ClusterInstance cluster, Map<String, Object> overrides) {
        Map<String, Object> config = new HashMap<>(overrides);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 300000);
        return cluster.producer(config);
    }

    private static Consumer<String, String> stringConsumer(ClusterInstance cluster, Map<String, Object> overrides) {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, 1000);
        config.putAll(overrides);
        return cluster.consumer(config);
    }

    private static void createTopic(Admin admin, int count, long drainTimeoutMs) throws Exception {
        createTopic(admin, count, 1, drainTimeoutMs);
    }

    private static void createTopic(Admin admin, int count, int replicationFactor, long drainTimeoutMs) throws Exception {
        // Without a write grace period the request fences the writes of the tail at once.
        NewTopic newTopic = new NewTopic(TOPIC, count, (short) replicationFactor).configs(Map.of(
            TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0",
            TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, Long.toString(drainTimeoutMs)));
        // The first request to a cluster that has just started can take a while on a busy machine.
        admin.createTopics(List.of(newTopic)).all().get(60, TimeUnit.SECONDS);
        waitForCount(admin, count);
    }

    private static TopicDescription describe(Admin admin) throws Exception {
        return admin.describeTopics(List.of(TOPIC)).allTopicNames().get(20, TimeUnit.SECONDS).get(TOPIC);
    }

    private static void waitForCount(Admin admin, int expected) throws Exception {
        TestUtils.waitForCondition(() -> describe(admin).partitions().size() == expected,
            90000, "Expected " + expected + " physical partitions");
    }

    private static void waitForDraining(Admin admin, int partition) throws Exception {
        TestUtils.waitForCondition(() -> {
            TopicDescription description = describe(admin);
            return description.partitions().size() > partition && description.partitions().get(partition).isDraining();
        }, 30000, "Expected draining partition " + partition);
    }
}
