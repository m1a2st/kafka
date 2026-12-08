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

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.NoReassignmentInProgressException;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.image.LocalReplicaChanges.WriteState;
import org.apache.kafka.image.TopicImage;
import org.apache.kafka.metadata.PartitionDrain;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.clients.PartitionDeletionTestUtils.CHECK_INTERVAL_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.WAIT_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.assertFails;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.consume;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.createTopic;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.decreaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.endOffset;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.hasLogDir;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.partition;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.produce;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.produceToLeader;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.producer;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.range;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.topicImage;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.values;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainState;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainWriteState;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForLogDirsGone;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForPartitionCount;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForProduceError;
import static org.apache.kafka.common.PartitionDrainState.CONFIRMED;
import static org.apache.kafka.common.PartitionDrainState.WRITE_GRACE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Draining does not restrict partition reassignment: a draining partition can be moved, the replicas that join
 * enforce the drain, and removal takes the partition away whether or not a reassignment is in progress.
 */
@ClusterTestDefaults(
    types = {Type.KRAFT},
    brokers = 3,
    serverProperties = {
        @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        @ClusterConfigProperty(key = "offsets.topic.replication.factor", value = "1"),
        @ClusterConfigProperty(key = "offsets.topic.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "partition.drain.check.interval.ms", value = CHECK_INTERVAL_MS)
    }
)
public class PartitionDeletionReassignmentTest {
    private static final long LONG_MS = 3600000L;

    private static List<Integer> replicas(Admin admin, String topic, int partition) throws Exception {
        return partition(admin, topic, partition).replicas().stream().map(Node::id).toList();
    }

    private static Map<TopicPartition, PartitionReassignment> reassignments(Admin admin) throws Exception {
        return admin.listPartitionReassignments().reassignments().get(30, TimeUnit.SECONDS);
    }

    private static void reassign(Admin admin, TopicPartition partition, List<Integer> replicas) throws Exception {
        admin.alterPartitionReassignments(Map.of(partition, Optional.of(new NewPartitionReassignment(replicas))))
            .all().get(30, TimeUnit.SECONDS);
    }

    private static void waitForReassignmentToComplete(Admin admin, TopicPartition partition, List<Integer> replicas) throws Exception {
        TestUtils.waitForCondition(() -> {
            TopicPartitionInfo info = partition(admin, partition.topic(), partition.partition());
            return info.replicas().stream().map(Node::id).toList().equals(replicas) && info.isr().size() == replicas.size() &&
                info.leader() != null && reassignments(admin).isEmpty();
        }, WAIT_MS, "The reassignment of " + partition + " to " + replicas + " did not complete");
    }

    /**
     * Wait until the leader has confirmed the partition at its current partition epoch, above the given epoch.
     */
    private static int waitForConfirmationAbove(ClusterInstance cluster, int brokerId, String topic, int partition,
                                                int previousEpoch) throws Exception {
        int[] confirmedEpoch = new int[1];
        TestUtils.waitForCondition(() -> {
            TopicImage image = topicImage(cluster, brokerId, topic);
            PartitionDrain drain = image == null ? null : image.drains().get(partition);
            if (drain == null || drain.confirmedPartitionEpoch() <= previousEpoch ||
                    !drain.isConfirmedAt(image.partitions().get(partition).partitionEpoch)) {
                return false;
            }
            confirmedEpoch[0] = drain.confirmedPartitionEpoch();
            return true;
        }, WAIT_MS, "Expected a confirmation of " + topic + "-" + partition + " above partition epoch " + previousEpoch);
        return confirmedEpoch[0];
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void testReassignmentDuringWriteGracePeriod(ClusterInstance cluster) throws Exception {
        String topic = "reassign-grace";
        TopicPartition tail = new TopicPartition(topic, 1);
        try (Admin admin = cluster.admin(); Producer<String, String> writer = producer(cluster)) {
            createTopic(admin, topic, Map.of(0, List.of(0), 1, List.of(0)), LONG_MS, LONG_MS);
            produce(writer, topic, range(0, 2), "before", 3);
            decreaseTo(admin, topic, 1);
            TopicPartitionInfo before = waitForDrainState(admin, topic, 1, WRITE_GRACE);

            reassign(admin, tail, List.of(1));
            waitForReassignmentToComplete(admin, tail, List.of(1));

            // The partition is draining as before, and its new replica takes writes during the grace period.
            TopicPartitionInfo after = waitForDrainState(admin, topic, 1, WRITE_GRACE);
            assertEquals(before.drainWriteFenceMs(), after.drainWriteFenceMs());
            assertEquals(before.drainDeadlineMs(), after.drainDeadlineMs());
            assertEquals(1, after.leader().id());
            waitForDrainWriteState(cluster, 1, topic, 1, WriteState.OPEN);
            waitForProduceError(cluster, admin, topic, 1, Errors.NONE);
            int records = (int) endOffset(admin, topic, 1);
            assertEquals(values("before", 1, 3), consume(cluster, topic, 1, records).subList(0, 3));
            waitForLogDirsGone(cluster, topic, 1, 1);

            // There is nothing to cancel once the reassignment is done, as for any partition.
            assertFails(NoReassignmentInProgressException.class,
                admin.alterPartitionReassignments(Map.of(tail, Optional.empty())).all());
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void testReassignmentOfFencedPartitionRenewsTheConfirmation(ClusterInstance cluster) throws Exception {
        String topic = "reassign-fenced";
        TopicPartition tail = new TopicPartition(topic, 1);
        try (Admin admin = cluster.admin();
             Producer<String, String> writer = producer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
            createTopic(admin, topic, Map.of(0, List.of(0), 1, List.of(0)), 0L, LONG_MS);
            produce(writer, topic, range(0, 2), "before", 3);
            decreaseTo(admin, topic, 1);
            TopicPartitionInfo before = waitForDrainState(admin, topic, 1, CONFIRMED);
            int firstEpoch = waitForConfirmationAbove(cluster, 0, topic, 1, -1);

            // The partition moves to two other brokers.
            reassign(admin, tail, List.of(1, 2));
            waitForReassignmentToComplete(admin, tail, List.of(1, 2));

            // Every step of the reassignment changed the partition epoch, so the confirmation of the old leader
            // was discarded. The new leader has confirmed for itself.
            int secondEpoch = waitForConfirmationAbove(cluster, 1, topic, 1, firstEpoch);
            TopicPartitionInfo after = waitForDrainState(admin, topic, 1, CONFIRMED);
            assertEquals(before.drainWriteFenceMs(), after.drainWriteFenceMs());
            assertEquals(before.drainDeadlineMs(), after.drainDeadlineMs());
            // The replicas that joined received the write fence with their assignment.
            waitForDrainWriteState(cluster, 1, topic, 1, WriteState.FENCED);
            waitForDrainWriteState(cluster, 2, topic, 1, WriteState.FENCED);
            assertEquals(Errors.NOT_LEADER_OR_FOLLOWER, produceToLeader(cluster, admin, topic, 1, "fenced"));
            assertEquals(values("before", 1, 3), consume(cluster, topic, 1, 3));
            waitForLogDirsGone(cluster, topic, 1, 1, 2);

            // Moving it back changes the epoch again, and the confirmation is renewed again.
            reassign(admin, tail, List.of(0));
            waitForReassignmentToComplete(admin, tail, List.of(0));
            waitForConfirmationAbove(cluster, 0, topic, 1, secondEpoch);
            assertEquals(CONFIRMED, waitForDrainState(admin, topic, 1, CONFIRMED).drainState());
            assertEquals(Errors.NOT_LEADER_OR_FOLLOWER, produceToLeader(cluster, admin, topic, 1, "fenced"));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void testCancelledReassignmentLeavesTheDrainInPlace(ClusterInstance cluster) throws Exception {
        String topic = "reassign-cancelled";
        TopicPartition tail = new TopicPartition(topic, 1);
        try (Admin admin = cluster.admin(); Producer<String, String> writer = producer(cluster)) {
            createTopic(admin, topic, Map.of(0, List.of(0), 1, List.of(0)), 0L, LONG_MS);
            produce(writer, topic, range(0, 2), "before", 3);
            decreaseTo(admin, topic, 1);
            TopicPartitionInfo before = waitForDrainState(admin, topic, 1, CONFIRMED);
            int firstEpoch = waitForConfirmationAbove(cluster, 0, topic, 1, -1);

            // The broker that is to receive a replica is down, so the reassignment stays in progress.
            cluster.shutdownBroker(2);
            reassign(admin, tail, List.of(0, 2));
            TestUtils.waitForCondition(() -> {
                PartitionReassignment reassignment = reassignments(admin).get(tail);
                return reassignment != null && reassignment.addingReplicas().equals(List.of(2));
            }, WAIT_MS, "The reassignment of the draining partition must be in progress");
            int secondEpoch = waitForConfirmationAbove(cluster, 0, topic, 1, firstEpoch);

            admin.alterPartitionReassignments(Map.of(tail, Optional.empty())).all().get(30, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> reassignments(admin).isEmpty() && replicas(admin, topic, 1).equals(List.of(0)),
                WAIT_MS, "The reassignment of the draining partition must be cancelled");

            // The drain is where it was, with a confirmation at the partition epoch after the cancellation.
            waitForConfirmationAbove(cluster, 0, topic, 1, secondEpoch);
            TopicPartitionInfo after = waitForDrainState(admin, topic, 1, CONFIRMED);
            assertEquals(before.drainWriteFenceMs(), after.drainWriteFenceMs());
            assertEquals(before.drainDeadlineMs(), after.drainDeadlineMs());
            assertEquals(Errors.NOT_LEADER_OR_FOLLOWER, produceToLeader(cluster, admin, topic, 1, "fenced"));
            assertEquals(values("before", 1, 3), consume(cluster, topic, 1, 3));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void testRemovalDuringReassignmentDeletesOldAndNewReplicas(ClusterInstance cluster) throws Exception {
        String topic = "reassign-removal";
        TopicPartition tail = new TopicPartition(topic, 1);
        try (Admin admin = cluster.admin();
             Producer<String, String> writer = producer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
            createTopic(admin, topic, Map.of(0, List.of(0), 1, List.of(0)), 0L, 20000L);
            produce(writer, topic, range(0, 2), "before", 3);
            decreaseTo(admin, topic, 1);
            TopicPartitionInfo before = waitForDrainState(admin, topic, 1, CONFIRMED);
            int firstEpoch = waitForConfirmationAbove(cluster, 0, topic, 1, -1);

            // One new replica joins and one cannot, because its broker is down: the reassignment is in progress
            // when the deadline passes.
            cluster.shutdownBroker(2);
            reassign(admin, tail, List.of(0, 1, 2));
            TestUtils.waitForCondition(() -> {
                PartitionReassignment reassignment = reassignments(admin).get(tail);
                return reassignment != null && partition(admin, topic, 1).isr().size() == 2;
            }, WAIT_MS, "The reassignment of the draining partition must be in progress with one new replica in sync");
            assertTrue(hasLogDir(cluster, 1, topic, 1));
            waitForConfirmationAbove(cluster, 0, topic, 1, firstEpoch);

            // Removal does not wait for the reassignment. It removes every replica and ends the reassignment.
            waitForPartitionCount(admin, topic, 1);
            assertTrue(System.currentTimeMillis() >= before.drainDeadlineMs().orElseThrow(), "The partition was removed before its deadline");
            assertTrue(reassignments(admin).isEmpty(), "No reassignment may be listed for a removed partition");
            waitForLogDirsGone(cluster, topic, 1, 2);

            cluster.startBroker(2);
            TestUtils.waitForCondition(() -> cluster.aliveBrokers().size() == 3, WAIT_MS, "Broker 2 must return");
            assertFalse(hasLogDir(cluster, 2, topic, 1));
            assertTrue(reassignments(admin).isEmpty());
            assertEquals(List.of(0), replicas(admin, topic, 0));
            assertEquals(values("before", 0, 3), consume(cluster, topic, 0, 3));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void testDeletePartitionsOnTailThatIsBeingReassigned(ClusterInstance cluster) throws Exception {
        String topic = "reassign-then-delete";
        TopicPartition tail = new TopicPartition(topic, 2);
        TopicPartition kept = new TopicPartition(topic, 0);
        try (Admin admin = cluster.admin();
             Producer<String, String> writer = producer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
            createTopic(admin, topic, Map.of(0, List.of(0), 1, List.of(0), 2, List.of(0)), 0L, 0L);
            produce(writer, topic, range(0, 3), "before", 3);

            // The tail and a partition that is kept are being reassigned to a broker that is down.
            cluster.shutdownBroker(2);
            admin.alterPartitionReassignments(Map.of(
                tail, Optional.of(new NewPartitionReassignment(List.of(0, 2))),
                kept, Optional.of(new NewPartitionReassignment(List.of(0, 2))))).all().get(30, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> reassignments(admin).keySet().equals(Set.of(tail, kept)), WAIT_MS,
                "Both reassignments must be in progress");

            // The request is accepted, and the tail is removed with its reassignment. The other one goes on.
            decreaseTo(admin, topic, 1);
            waitForPartitionCount(admin, topic, 1);
            TestUtils.waitForCondition(() -> reassignments(admin).keySet().equals(Set.of(kept)), WAIT_MS,
                "Only the reassignment of the retained partition must be left");
            waitForLogDirsGone(cluster, topic, 1, 2);
            waitForLogDirsGone(cluster, topic, 2, 2);

            cluster.startBroker(2);
            waitForReassignmentToComplete(admin, kept, List.of(0, 2));
            assertFalse(hasLogDir(cluster, 2, topic, 2));
            assertEquals(values("before", 0, 3), consume(cluster, topic, 0, 3));
        }
    }
}
