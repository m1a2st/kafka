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
import java.util.TreeSet;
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
 * pattern subscriptions, static members, rebalance listeners and manual assignment, through draining, physical
 * removal and recreation of the removed IDs.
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
        @ClusterConfigProperty(key = "partition.drain.confirmation.interval.ms", value = "200")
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
                    member.consumer.poll(Duration.ofMillis(20)).forEach(record -> values.add(record.value()));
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
                .append(new TreeSet<>(member.consumer.assignment().stream().map(TopicPartition::partition).toList()))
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

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2)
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
            admin.deletePartitions(Map.of(TOPIC, 2)).all().get(20, TimeUnit.SECONDS);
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

            // The removed IDs come back holding more records than any of the old offsets.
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
     * Every member that owned a removed partition was told so by its listener, and the offsets of the removed
     * partitions went away with them while the retained ones were left alone.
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
                    .get(20, TimeUnit.SECONDS).keySet().equals(RETAINED);
            }, 60000, "Offsets of removed partitions were not cleaned for " + group.id);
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
            assertEquals(6L, committed.get(TP2).offset(), group.id);
            assertEquals(6L, committed.get(TP3).offset(), group.id);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2)
    @Timeout(600)
    public void groupsThatCommitDuringRevocationFollowPartitionRemoval(ClusterInstance cluster) throws Exception {
        List<Group> groups = new ArrayList<>();
        try (Admin admin = cluster.admin(); Producer<String, String> producer = stringProducer(cluster, Map.of())) {
            createTopic(admin, 4, 0);
            produce(producer, "active", List.of(0, 1, 2, 3), 3);
            groups.addAll(committingGroups(cluster));
            waitForGroups(groups, ALL, values("active", List.of(0, 1, 2, 3), 3), "active");
            groups.forEach(group -> group.longestPollMs = 0);

            admin.deletePartitions(Map.of(TOPIC, 2)).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, 2);
            produce(producer, "removed", List.of(0, 1), 3);
            Set<String> removedValues = values("removed", List.of(0, 1), 3);

            // Every group is given the same time, so that one group's trouble does not hide another's.
            long removedAt = System.currentTimeMillis();
            Map<String, Long> settledAfterMs = new HashMap<>();
            while (settledAfterMs.size() < groups.size() && System.currentTimeMillis() - removedAt < 150000) {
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
                boolean ok = settled != null && settled < 30000 && group.pollFailures.isEmpty() && group.longestPollMs < 10000;
                healthy &= ok;
                report.append("\n  ").append(ok ? "ok      " : "TROUBLE ").append(group.id)
                    .append(settled == null ? ": never settled on the retained partitions" : ": settled after " + settled + " ms")
                    .append(", longest poll() " + group.longestPollMs + " ms")
                    .append(", poll() failures " + group.pollFailures)
                    .append(", ").append(group.describe());
            }
            assertTrue(healthy, "Removing partitions must not stall or fail a consumer that commits while they are revoked:" + report);
        } finally {
            groups.forEach(group -> group.members.forEach(member -> {
                try {
                    member.consumer.close(CloseOptions.timeout(Duration.ofSeconds(5)));
                } catch (RuntimeException e) {
                    // Closing revokes the remaining partitions, and must not hide what the test found.
                }
            }));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2)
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
            configs.forEach((id, config) -> groups.add(group(cluster, id, 2, config, subscriptions)));

            Set<TopicPartition> everything = new HashSet<>(ALL);
            everything.addAll(otherPartitions);
            Set<String> activeValues = values("active", List.of(0, 1, 2, 3), 3);
            activeValues.addAll(values("other-active", List.of(0, 1), 3));
            waitForGroups(groups, everything, activeValues, "active");
            commitAll(groups);

            admin.deletePartitions(Map.of(TOPIC, 2)).all().get(20, TimeUnit.SECONDS);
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

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2, brokers = 3, serverProperties = {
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
            admin.deletePartitions(Map.of(TOPIC, 1)).all().get(20, TimeUnit.SECONDS);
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
                    assertTrue(DELETED.containsAll(e.partitions()), "Unexpected invalid offsets for " + e.partitions());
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

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_4_IV2)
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
            admin.deletePartitions(Map.of(TOPIC, 2)).all().get(20, TimeUnit.SECONDS);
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

            // The removed IDs come back holding more records than the positions that the consumers still remember.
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
     * A commit that arrives for a partition that no longer exists must not leave an offset behind.
     */
    private static void verifyLateCommitDoesNotLinger(Admin admin, ManualConsumers manual) throws Exception {
        for (String protocol : List.of("classic", "consumer")) {
            String groupId = "consumer-manual-" + protocol;
            try {
                manual.consumers.get(protocol + "-with-group")
                    .commitSync(Map.of(TP3, new OffsetAndMetadata(99L)), Duration.ofSeconds(10));
            } catch (KafkaException e) {
                // The coordinator may refuse it outright.
            }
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

    private static void verifyRecreatedPartitionsWereReadFromTheirBeginning(ManualConsumers manual) {
        for (Map.Entry<String, Consumer<String, String>> entry : manual.consumers.entrySet()) {
            String name = entry.getKey();
            assertEquals(0L, manual.firstRecreatedOffset.get(name).get(TP2), name + " skipped the beginning of recreated partition 2");
            assertEquals(0L, manual.firstRecreatedOffset.get(name).get(TP3), name + " skipped the beginning of recreated partition 3");
            assertEquals(6L, entry.getValue().position(TP2), name);
            assertEquals(Map.of(TP2, 6L, TP3, 6L), entry.getValue().endOffsets(DELETED), name);
            assertNotNull(entry.getValue().offsetsForTimes(Map.of(TP2, 0L)).get(TP2), name);
        }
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
        NewTopic newTopic = new NewTopic(TOPIC, count, (short) replicationFactor)
            .configs(Map.of(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, Long.toString(drainTimeoutMs)));
        admin.createTopics(List.of(newTopic)).all().get(20, TimeUnit.SECONDS);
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
