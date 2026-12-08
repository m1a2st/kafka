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

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.ElectionType;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.clients.PartitionDeletionTestUtils.CHECK_INTERVAL_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.SEAL_HOLD_TIMEOUT_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.WAIT_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.assertFails;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.consume;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.createTopic;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.decreaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.describe;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.drainStates;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.drainWriteState;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.endOffset;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.holdSealed;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.increaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.partition;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.partitionCount;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.produce;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.produceToLeader;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.producer;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.range;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.restartBroker;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.shutdownActiveController;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.topicImage;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.values;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForActive;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainState;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainStates;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainWriteState;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForLogDirsGone;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForPartitionCount;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForProduceError;
import static org.apache.kafka.common.PartitionDrainState.CONFIRMED;
import static org.apache.kafka.common.PartitionDrainState.NOT_DRAINING;
import static org.apache.kafka.common.PartitionDrainState.READY_FOR_REMOVAL;
import static org.apache.kafka.common.PartitionDrainState.SEALED;
import static org.apache.kafka.common.PartitionDrainState.WRITES_FENCED;
import static org.apache.kafka.common.PartitionDrainState.WRITE_GRACE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A drain is committed metadata: it goes on across failures of the controller, restarts of brokers and changes
 * of the partition leader, and it waits for a leader where only a leader can say that removal is safe.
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
public class PartitionDeletionFailoverTest {
    private static final long LONG_MS = 3600000L;

    /**
     * The drain of the partition as the broker's applied metadata records it, or null if it is not draining.
     */
    private static PartitionDrain drain(ClusterInstance cluster, int brokerId, String topic, int partition) {
        TopicImage image = topicImage(cluster, brokerId, topic);
        return image == null ? null : image.drains().get(partition);
    }

    /**
     * Wait until the leader has confirmed the partition at its current partition epoch, at an epoch above the
     * given one, and return that epoch.
     */
    private static int waitForConfirmationAbove(ClusterInstance cluster, int brokerId, String topic, int partition,
                                                int previousEpoch) throws Exception {
        TestUtils.waitForCondition(() -> {
            TopicImage image = topicImage(cluster, brokerId, topic);
            PartitionDrain drain = image == null ? null : image.drains().get(partition);
            return drain != null && drain.confirmedPartitionEpoch() > previousEpoch &&
                drain.isConfirmedAt(image.partitions().get(partition).partitionEpoch);
        }, WAIT_MS, () -> "Expected a confirmation of " + topic + "-" + partition + " above partition epoch " +
            previousEpoch + " but found " + drain(cluster, brokerId, topic, partition));
        return drain(cluster, brokerId, topic, partition).confirmedPartitionEpoch();
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, controllers = 3)
    @Timeout(300)
    public void testControllerFailoverDuringWriteGracePeriodKeepsThePlannedTimes(ClusterInstance cluster) throws Exception {
        String topic = "failover-grace";
        try (Admin admin = cluster.admin(); Producer<String, String> writer = producer(cluster)) {
            createTopic(admin, topic, 3, 1, LONG_MS, LONG_MS);
            produce(writer, topic, range(0, 3), "before", 2);
            decreaseTo(admin, topic, 1);
            TopicPartitionInfo before = waitForDrainState(admin, topic, 2, WRITE_GRACE);

            shutdownActiveController(cluster);

            // The new controller knows the drain: it accepts the same target again without changing anything
            // and refuses a target that would reopen.
            decreaseTo(admin, topic, 1);
            assertFails(InvalidPartitionsException.class,
                admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(2))).all());
            waitForDrainStates(admin, topic, NOT_DRAINING, WRITE_GRACE, WRITE_GRACE);
            TopicPartitionInfo after = partition(admin, topic, 2);
            assertEquals(before.drainWriteFenceMs(), after.drainWriteFenceMs());
            assertEquals(before.drainDeadlineMs(), after.drainDeadlineMs());
            assertEquals(Errors.NONE, produceToLeader(cluster, admin, topic, 2, "grace"));

            // It can also cancel the drain.
            increaseTo(admin, topic, 3);
            waitForActive(admin, topic, 3);
            assertEquals(3L, endOffset(admin, topic, 2));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, controllers = 3)
    @Timeout(300)
    public void testControllerFailoverAcrossTheWriteFence(ClusterInstance cluster) throws Exception {
        String topic = "failover-fence";
        long graceMs = 4000L;
        long timeoutMs = 5000L;
        try (Admin admin = cluster.admin(); Producer<String, String> writer = producer(cluster)) {
            createTopic(admin, topic, 2, 1, graceMs, timeoutMs);
            produce(writer, topic, range(0, 2), "before", 2);
            decreaseTo(admin, topic, 1);
            long plannedFenceMs = waitForDrainState(admin, topic, 1, WRITE_GRACE).drainWriteFenceMs().orElseThrow();

            // The controller fails while the grace period is running. Whichever controller is active when the
            // period ends records the fence, at that time or later, and the whole drain interval follows it.
            shutdownActiveController(cluster);
            TopicPartitionInfo fenced = waitForDrainState(admin, topic, 1, WRITES_FENCED, CONFIRMED);
            long recordedFenceMs = fenced.drainWriteFenceMs().orElseThrow();
            assertTrue(recordedFenceMs >= plannedFenceMs, "The fence was recorded " + (plannedFenceMs - recordedFenceMs) + " ms early");
            assertEquals(recordedFenceMs + timeoutMs, fenced.drainDeadlineMs().orElseThrow());
            waitForProduceError(cluster, admin, topic, 1, Errors.NOT_LEADER_OR_FOLLOWER);

            waitForPartitionCount(admin, topic, 1);
            assertTrue(System.currentTimeMillis() >= recordedFenceMs + timeoutMs, "The partition was removed before its deadline");
            assertEquals(values("before", 0, 2), consume(cluster, topic, 0, 2));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, controllers = 3)
    @Timeout(300)
    public void testControllerFailoverKeepsTheConfirmationAndRemovesAfterTheDeadline(ClusterInstance cluster) throws Exception {
        String topic = "failover-confirmed";
        int brokerId = cluster.brokerIds().iterator().next();
        try (Admin admin = cluster.admin(); Producer<String, String> writer = producer(cluster)) {
            createTopic(admin, topic, 2, 1, 0L, 15000L);
            produce(writer, topic, range(0, 2), "before", 2);
            decreaseTo(admin, topic, 1);
            TopicPartitionInfo before = waitForDrainState(admin, topic, 1, CONFIRMED);
            PartitionDrain confirmed = drain(cluster, brokerId, topic, 1);

            shutdownActiveController(cluster);

            // A recorded confirmation survives the failover: the partition epoch has not changed, so the new
            // controller does not ask the leader again.
            decreaseTo(admin, topic, 1);
            assertEquals(CONFIRMED, partition(admin, topic, 1).drainState());
            assertEquals(confirmed, drain(cluster, brokerId, topic, 1));
            assertEquals(before.drainDeadlineMs(), partition(admin, topic, 1).drainDeadlineMs());

            waitForPartitionCount(admin, topic, 1);
            assertTrue(System.currentTimeMillis() >= before.drainDeadlineMs().orElseThrow(),
                "The new controller removed the partition before its deadline");
            waitForLogDirsGone(cluster, topic, 1);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, controllers = 3, brokers = 2)
    @Timeout(300)
    public void testControllerFailoverAndBrokerRestartWhileSealed(ClusterInstance cluster) throws Exception {
        String topic = "failover-sealed";
        try (Admin admin = cluster.admin(); Producer<String, String> writer = producer(cluster)) {
            createTopic(admin, topic, Map.of(0, List.of(0), 1, List.of(0), 2, List.of(1)), 0L, SEAL_HOLD_TIMEOUT_MS);
            produce(writer, topic, range(0, 3), "before", 3);
            decreaseTo(admin, topic, 1);
            // Partition 2 is sealed, and its leader does not get its final offset through to the controller.
            // Partition 1 has reported and waits for the partition above it.
            assertEquals(1, holdSealed(cluster, admin, topic, 2));
            waitForDrainStates(admin, topic, NOT_DRAINING, READY_FOR_REMOVAL, SEALED);
            assertEquals(3L, drain(cluster, 0, topic, 1).finalOffset());
            PartitionDrain sealed = drain(cluster, 0, topic, 2);

            shutdownActiveController(cluster);

            // The seal and the final offset that was recorded are still there under the new controller.
            decreaseTo(admin, topic, 1);
            assertEquals(List.of(NOT_DRAINING, READY_FOR_REMOVAL, SEALED), drainStates(admin, topic));
            assertEquals(sealed, drain(cluster, 0, topic, 2));
            assertEquals(3L, drain(cluster, 0, topic, 1).finalOffset());
            for (int tail = 1; tail < 3; tail++) {
                assertEquals(Errors.NOT_LEADER_OR_FOLLOWER, produceToLeader(cluster, admin, topic, tail, "sealed"));
                assertEquals(values("before", tail, 3), consume(cluster, topic, tail, 3));
            }

            // The leader of partition 1 restarts. It installs the seal again, and the final offset that it had
            // reported stays valid although its leader epoch has changed.
            restartBroker(cluster, 0);
            waitForDrainWriteState(cluster, 0, topic, 1, WriteState.SEALED);
            waitForDrainStates(admin, topic, NOT_DRAINING, READY_FOR_REMOVAL, SEALED);
            waitForProduceError(cluster, admin, topic, 1, Errors.NOT_LEADER_OR_FOLLOWER);
            assertEquals(3L, drain(cluster, 0, topic, 1).finalOffset());

            // The leader of partition 2 restarts and reports its final offset. Both partitions are removed.
            restartBroker(cluster, 1);
            waitForPartitionCount(admin, topic, 1);
            waitForLogDirsGone(cluster, topic, 1);
            waitForLogDirsGone(cluster, topic, 2);
            assertEquals(3L, topicImage(cluster, 0, topic).removedPartitions().get(2).finalOffset());
            assertEquals(values("before", 0, 3), consume(cluster, topic, 0, 3));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void testBrokerRestartDuringWriteGracePeriodKeepsAcceptingWrites(ClusterInstance cluster) throws Exception {
        String topic = "restart-grace";
        int brokerId = cluster.brokerIds().iterator().next();
        try (Admin admin = cluster.admin(); Producer<String, String> writer = producer(cluster)) {
            createTopic(admin, topic, 2, 1, LONG_MS, LONG_MS);
            produce(writer, topic, range(0, 2), "before", 2);
            decreaseTo(admin, topic, 1);
            TopicPartitionInfo before = waitForDrainState(admin, topic, 1, WRITE_GRACE);

            restartBroker(cluster, brokerId);

            TopicPartitionInfo after = waitForDrainState(admin, topic, 1, WRITE_GRACE);
            assertEquals(before.drainWriteFenceMs(), after.drainWriteFenceMs());
            assertEquals(before.drainDeadlineMs(), after.drainDeadlineMs());
            waitForDrainWriteState(cluster, brokerId, topic, 1, WriteState.OPEN);
            waitForProduceError(cluster, admin, topic, 1, Errors.NONE);
            assertEquals(values("before", 1, 2), consume(cluster, topic, 1, 3).subList(0, 2));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void testBrokerRestartWhileFencedInstallsTheFenceAndConfirmsAgain(ClusterInstance cluster) throws Exception {
        String topic = "restart-fenced";
        int brokerId = cluster.brokerIds().iterator().next();
        try (Admin admin = cluster.admin(); Producer<String, String> writer = producer(cluster)) {
            createTopic(admin, topic, 2, 1, 0L, LONG_MS);
            produce(writer, topic, range(0, 2), "before", 2);
            decreaseTo(admin, topic, 1);
            TopicPartitionInfo before = waitForDrainState(admin, topic, 1, CONFIRMED);
            int confirmedEpoch = waitForConfirmationAbove(cluster, brokerId, topic, 1, -1);
            waitForProduceError(cluster, admin, topic, 1, Errors.NOT_LEADER_OR_FOLLOWER);

            restartBroker(cluster, brokerId);

            // The restart changed the partition epoch, which voided the confirmation. The broker installs the
            // fence from the metadata it loads and confirms the partition at its new epoch.
            waitForConfirmationAbove(cluster, brokerId, topic, 1, confirmedEpoch);
            TopicPartitionInfo after = waitForDrainState(admin, topic, 1, CONFIRMED);
            assertEquals(before.drainWriteFenceMs(), after.drainWriteFenceMs());
            assertEquals(before.drainDeadlineMs(), after.drainDeadlineMs());
            assertEquals(WriteState.FENCED, drainWriteState(cluster, brokerId, topic, 1));
            assertEquals(WriteState.OPEN, drainWriteState(cluster, brokerId, topic, 0));
            assertEquals(Errors.NOT_LEADER_OR_FOLLOWER, produceToLeader(cluster, admin, topic, 1, "fenced"));
            assertEquals(Errors.NONE, produceToLeader(cluster, admin, topic, 0, "kept"));
            assertEquals(values("before", 1, 2), consume(cluster, topic, 1, 2));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, serverProperties = {
        @ClusterConfigProperty(key = "metadata.log.max.snapshot.interval.ms", value = "1000")
    })
    @Timeout(300)
    public void testBrokerRestartFromSnapshotTakenDuringDrain(ClusterInstance cluster) throws Exception {
        String inGrace = "snapshot-grace";
        String fenced = "snapshot-fenced";
        int brokerId = cluster.brokerIds().iterator().next();
        try (Admin admin = cluster.admin(); Producer<String, String> writer = producer(cluster)) {
            createTopic(admin, inGrace, 2, 1, LONG_MS, LONG_MS);
            createTopic(admin, fenced, 2, 1, 0L, LONG_MS);
            produce(writer, inGrace, range(0, 2), "before", 2);
            produce(writer, fenced, range(0, 2), "before", 2);
            admin.deletePartitions(Map.of(
                inGrace, PartitionsToDelete.decreaseTo(1),
                fenced, PartitionsToDelete.decreaseTo(1))).all().get(30, TimeUnit.SECONDS);
            TopicPartitionInfo graceBefore = waitForDrainState(admin, inGrace, 1, WRITE_GRACE);
            TopicPartitionInfo fencedBefore = waitForDrainState(admin, fenced, 1, CONFIRMED);

            // The broker writes a snapshot that contains both drains, and starts again from it.
            BrokerServer broker = (BrokerServer) cluster.brokers().get(brokerId);
            long drainOffset = broker.sharedServer().loader().lastAppliedOffset();
            TestUtils.waitForCondition(() -> broker.raftManager().raftLog().latestSnapshotId()
                .map(snapshot -> snapshot.offset() > drainOffset).orElse(false), WAIT_MS, "No snapshot was written during the drain");
            restartBroker(cluster, brokerId);

            // It installs the write fence only for the drain whose writes are fenced.
            TopicPartitionInfo graceAfter = waitForDrainState(admin, inGrace, 1, WRITE_GRACE);
            TopicPartitionInfo fencedAfter = waitForDrainState(admin, fenced, 1, CONFIRMED);
            assertEquals(graceBefore.drainWriteFenceMs(), graceAfter.drainWriteFenceMs());
            assertEquals(graceBefore.drainDeadlineMs(), graceAfter.drainDeadlineMs());
            assertEquals(fencedBefore.drainWriteFenceMs(), fencedAfter.drainWriteFenceMs());
            assertEquals(fencedBefore.drainDeadlineMs(), fencedAfter.drainDeadlineMs());
            waitForDrainWriteState(cluster, brokerId, inGrace, 1, WriteState.OPEN);
            waitForDrainWriteState(cluster, brokerId, fenced, 1, WriteState.FENCED);
            waitForProduceError(cluster, admin, inGrace, 1, Errors.NONE);
            waitForProduceError(cluster, admin, fenced, 1, Errors.NOT_LEADER_OR_FOLLOWER);
            assertEquals(values("before", 1, 2), consume(cluster, fenced, 1, 2));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, brokers = 2)
    @Timeout(300)
    public void testLeaderFailoverOfFencedPartitionRenewsTheConfirmation(ClusterInstance cluster) throws Exception {
        String topic = "leader-failover-fenced";
        try (Admin admin = cluster.admin();
             Producer<String, String> writer = producer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
            createTopic(admin, topic, Map.of(0, List.of(0, 1), 1, List.of(0, 1)), 0L, LONG_MS);
            produce(writer, topic, range(0, 2), "before", 4);
            decreaseTo(admin, topic, 1);
            TopicPartitionInfo before = waitForDrainState(admin, topic, 1, CONFIRMED);
            int firstLeader = before.leader().id();
            int other = 1 - firstLeader;
            int firstEpoch = waitForConfirmationAbove(cluster, other, topic, 1, -1);
            // The follower has installed the fence as well.
            waitForDrainWriteState(cluster, other, topic, 1, WriteState.FENCED);

            cluster.shutdownBroker(firstLeader);
            TestUtils.waitForCondition(() -> {
                Node leader = partition(admin, topic, 1).leader();
                return leader != null && leader.id() == other;
            }, WAIT_MS, "The other replica must take over the draining partition");

            // The confirmation of the old leader does not apply any more. The new leader rejects writes and
            // confirms for itself.
            int secondEpoch = waitForConfirmationAbove(cluster, other, topic, 1, firstEpoch);
            TopicPartitionInfo after = waitForDrainState(admin, topic, 1, CONFIRMED);
            assertEquals(before.drainWriteFenceMs(), after.drainWriteFenceMs());
            assertEquals(before.drainDeadlineMs(), after.drainDeadlineMs());
            assertEquals(Errors.NOT_LEADER_OR_FOLLOWER, produceToLeader(cluster, admin, topic, 1, "fenced"));
            assertEquals(values("before", 1, 4), consume(cluster, topic, 1, 4));

            // When the first leader returns and joins the ISR, the partition epoch changes once more.
            cluster.startBroker(firstLeader);
            TestUtils.waitForCondition(() -> partition(admin, topic, 1).isr().size() == 2, WAIT_MS,
                "The restarted broker must rejoin the draining partition");
            waitForConfirmationAbove(cluster, other, topic, 1, secondEpoch);
            waitForDrainWriteState(cluster, firstLeader, topic, 1, WriteState.FENCED);
            assertEquals(2, partitionCount(admin, topic));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, brokers = 2)
    @Timeout(300)
    public void testLeaderFailoverOfSealedPartitionLetsTheNewLeaderReport(ClusterInstance cluster) throws Exception {
        String topic = "leader-failover-sealed";
        String control = "leader-failover-sealed-control";
        try (Admin admin = cluster.admin();
             Producer<String, String> writer = producer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
            createTopic(admin, topic, Map.of(0, List.of(0, 1), 1, List.of(1, 0)), 0L, SEAL_HOLD_TIMEOUT_MS);
            createTopic(admin, control, Map.of(0, List.of(0), 1, List.of(0)), 0L, 0L);
            produce(writer, topic, range(0, 2), "before", 5);
            decreaseTo(admin, topic, 1);
            int sealedLeader = holdSealed(cluster, admin, topic, 1);
            int other = 1 - sealedLeader;
            waitForDrainWriteState(cluster, other, topic, 1, WriteState.SEALED);

            // The partition stays sealed for as long as its leader does not report, while the periodic check
            // keeps running: a partition of another topic is drained and removed meanwhile.
            decreaseTo(admin, control, 1);
            waitForPartitionCount(admin, control, 1);
            assertEquals(SEALED, partition(admin, topic, 1).drainState());
            assertEquals(Errors.NOT_LEADER_OR_FOLLOWER, produceToLeader(cluster, admin, topic, 1, "sealed"));
            assertEquals(values("before", 1, 5), consume(cluster, topic, 1, 5));

            // The leader fails. The replica that takes over reports its own final offset, and the partition is removed.
            cluster.shutdownBroker(sealedLeader);
            waitForPartitionCount(admin, topic, 1);
            waitForLogDirsGone(cluster, topic, 1, sealedLeader);
            assertEquals(5L, topicImage(cluster, other, topic).removedPartitions().get(1).finalOffset());

            // The broker that was down during the removal discards its replica when it returns.
            cluster.startBroker(sealedLeader);
            waitForLogDirsGone(cluster, topic, 1);
            TestUtils.waitForCondition(() -> partition(admin, topic, 0).isr().size() == 2, WAIT_MS,
                "The restarted broker must rejoin the retained partition");
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, brokers = 2)
    @Timeout(300)
    public void testLeaderlessPartitionBlocksRemovalOfItselfAndOfLowerIds(ClusterInstance cluster) throws Exception {
        String topic = "leaderless";
        String control = "leaderless-control";
        try (Admin admin = cluster.admin(); Producer<String, String> writer = producer(cluster)) {
            createTopic(admin, topic, Map.of(0, List.of(0), 1, List.of(0), 2, List.of(1)), 0L, 0L);
            createTopic(admin, control, Map.of(0, List.of(0), 1, List.of(0)), 0L, 0L);
            produce(writer, topic, range(0, 3), "before", 2);

            cluster.shutdownBroker(1);
            TestUtils.waitForCondition(() -> partition(admin, topic, 2).leader() == null, WAIT_MS,
                "Partition 2 must be left without a leader");
            admin.deletePartitions(Map.of(
                topic, PartitionsToDelete.decreaseTo(1),
                control, PartitionsToDelete.decreaseTo(1))).all().get(30, TimeUnit.SECONDS);
            waitForPartitionCount(admin, control, 1);

            // Nobody can confirm partition 2. Partition 1 is confirmed and past its deadline, but it is not
            // removed around the partition above it.
            waitForDrainStates(admin, topic, NOT_DRAINING, CONFIRMED, WRITES_FENCED);
            assertNull(partition(admin, topic, 2).leader());
            assertTrue(partition(admin, topic, 1).drainDeadlineMs().orElseThrow() <= System.currentTimeMillis());
            assertEquals(values("before", 1, 2), consume(cluster, topic, 1, 2));

            // Removal goes on when a leader returns.
            cluster.startBroker(1);
            waitForPartitionCount(admin, topic, 1);
            waitForLogDirsGone(cluster, topic, 1);
            waitForLogDirsGone(cluster, topic, 2);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, brokers = 2)
    @Timeout(300)
    public void testLeaderlessDrainCanBeReopenedAndItsTopicDeleted(ClusterInstance cluster) throws Exception {
        String topic = "leaderless-reopen";
        try (Admin admin = cluster.admin(); Producer<String, String> writer = producer(cluster)) {
            createTopic(admin, topic, Map.of(0, List.of(0), 1, List.of(0), 2, List.of(1)), 0L, 0L);
            produce(writer, topic, range(0, 3), "before", 2);
            cluster.shutdownBroker(1);
            TestUtils.waitForCondition(() -> partition(admin, topic, 2).leader() == null, WAIT_MS,
                "Partition 2 must be left without a leader");
            decreaseTo(admin, topic, 1);
            waitForDrainStates(admin, topic, NOT_DRAINING, CONFIRMED, WRITES_FENCED);

            // The drain of a partition without a leader can be cancelled.
            increaseTo(admin, topic, 3);
            waitForDrainStates(admin, topic, NOT_DRAINING, NOT_DRAINING, NOT_DRAINING);
            assertEquals(Errors.NONE, produceToLeader(cluster, admin, topic, 1, "reopened"));

            // Or the topic can be deleted while the drain is blocked.
            decreaseTo(admin, topic, 1);
            waitForDrainStates(admin, topic, NOT_DRAINING, CONFIRMED, WRITES_FENCED);
            admin.deleteTopics(List.of(topic)).all().get(30, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> {
                try {
                    describe(admin, topic);
                    return false;
                } catch (ExecutionException e) {
                    return e.getCause() instanceof UnknownTopicOrPartitionException;
                }
            }, WAIT_MS, "The topic must be deleted");
            // The broker that was down discards its replica when it returns.
            cluster.startBroker(1);
            for (int id = 0; id < 3; id++) {
                waitForLogDirsGone(cluster, topic, id);
            }
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, brokers = 2)
    @Timeout(300)
    public void testFollowerFailureAndReturnDuringDrain(ClusterInstance cluster) throws Exception {
        String topic = "follower-failure";
        try (Admin admin = cluster.admin();
             Producer<String, String> writer = producer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
            createTopic(admin, topic, Map.of(0, List.of(0, 1), 1, List.of(0, 1)), 0L, 20000L);
            produce(writer, topic, range(0, 2), "before", 4);
            decreaseTo(admin, topic, 1);
            TopicPartitionInfo before = waitForDrainState(admin, topic, 1, CONFIRMED);
            int leader = before.leader().id();
            int follower = 1 - leader;
            int firstEpoch = waitForConfirmationAbove(cluster, leader, topic, 1, -1);

            // The follower fails and leaves the ISR: the leader confirms again at the new partition epoch.
            cluster.shutdownBroker(follower);
            int secondEpoch = waitForConfirmationAbove(cluster, leader, topic, 1, firstEpoch);
            assertEquals(1, partition(admin, topic, 1).isr().size());
            assertEquals(before.drainDeadlineMs(), partition(admin, topic, 1).drainDeadlineMs());

            // It returns before or after the deadline. Either way the partition is removed after the deadline
            // and no broker keeps a replica of it.
            cluster.startBroker(follower);
            waitForPartitionCount(admin, topic, 1);
            assertTrue(System.currentTimeMillis() >= before.drainDeadlineMs().orElseThrow());
            assertTrue(secondEpoch > firstEpoch);
            waitForLogDirsGone(cluster, topic, 1);
            TestUtils.waitForCondition(() -> partition(admin, topic, 0).isr().size() == 2, WAIT_MS,
                "The restarted broker must rejoin the retained partition");
            assertEquals(values("before", 0, 4), consume(cluster, topic, 0, 4));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, brokers = 2)
    @Timeout(300)
    public void testUncleanLeaderElectionDuringDrainNeedsANewConfirmation(ClusterInstance cluster) throws Exception {
        String topic = "unclean-election";
        TopicPartition tail = new TopicPartition(topic, 1);
        try (Admin admin = cluster.admin();
             Producer<String, String> writer = producer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
            createTopic(admin, topic, Map.of(0, List.of(0, 1), 1, List.of(0, 1)), 0L, LONG_MS);
            produce(writer, topic, range(0, 2), "before", 4);
            decreaseTo(admin, topic, 1);
            TopicPartitionInfo before = waitForDrainState(admin, topic, 1, CONFIRMED);
            int leader = before.leader().id();
            int follower = 1 - leader;
            int firstEpoch = waitForConfirmationAbove(cluster, leader, topic, 1, -1);

            // The follower leaves the ISR, then the leader stops as well: no in-sync replica is left.
            cluster.shutdownBroker(follower);
            TestUtils.waitForCondition(() -> partition(admin, topic, 1).isr().size() == 1, WAIT_MS,
                "The stopped follower must leave the ISR");
            cluster.shutdownBroker(leader);
            cluster.startBroker(follower);
            TestUtils.waitForCondition(() -> partition(admin, topic, 1).leader() == null, WAIT_MS,
                "The replica that is not in sync must not become leader by itself");
            assertEquals(WRITES_FENCED, partition(admin, topic, 1).drainState(), "A partition without a leader has no current confirmation");

            // An operator elects the replica that is not in sync.
            TestUtils.waitForCondition(() -> {
                Optional<Throwable> error = admin.electLeaders(ElectionType.UNCLEAN, Set.of(tail)).partitions()
                    .get(30, TimeUnit.SECONDS).get(tail);
                Node elected = partition(admin, topic, 1).leader();
                return (error == null || error.isEmpty() || elected != null) && elected != null && elected.id() == follower;
            }, WAIT_MS, "The unclean election must make the remaining replica the leader");

            // The partition is still draining with the times it was given. The new leader rejects writes and
            // has to confirm for itself before the partition can be removed.
            waitForConfirmationAbove(cluster, follower, topic, 1, firstEpoch);
            TopicPartitionInfo after = waitForDrainState(admin, topic, 1, CONFIRMED);
            assertEquals(before.drainWriteFenceMs(), after.drainWriteFenceMs());
            assertEquals(before.drainDeadlineMs(), after.drainDeadlineMs());
            assertEquals(Errors.NOT_LEADER_OR_FOLLOWER, produceToLeader(cluster, admin, topic, 1, "fenced"));
        }
    }
}
