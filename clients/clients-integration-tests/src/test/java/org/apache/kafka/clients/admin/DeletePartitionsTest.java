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
import org.apache.kafka.common.PartitionDrainState;
import org.apache.kafka.common.TopicCollection;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.message.DescribeTopicPartitionsResponseData.DescribeTopicPartitionsResponsePartition;
import org.apache.kafka.common.message.MetadataResponseData.MetadataResponsePartition;
import org.apache.kafka.common.requests.DescribeTopicPartitionsRequest;
import org.apache.kafka.common.requests.DescribeTopicPartitionsResponse;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.server.IntegrationTestUtils;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.clients.PartitionDeletionTestUtils.CHECK_INTERVAL_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.WAIT_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.assertFails;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.beginningOffset;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.consume;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.consumer;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.createTopic;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.decreaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.describe;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.drainStates;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.endOffset;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.hasLogDir;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.increaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.partition;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.partitionCount;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.partitionIds;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.produce;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.producer;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.range;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.unawareProducer;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.values;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForActive;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainState;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainStates;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainingFrom;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForLogDirsGone;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForPartitionCount;
import static org.apache.kafka.common.PartitionDrainState.CONFIRMED;
import static org.apache.kafka.common.PartitionDrainState.NOT_DRAINING;
import static org.apache.kafka.common.PartitionDrainState.UNKNOWN;
import static org.apache.kafka.common.PartitionDrainState.WRITES_FENCED;
import static org.apache.kafka.common.PartitionDrainState.WRITE_GRACE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The lifecycle of a partition deletion from the request to the removal: the write grace period, the write
 * fence, the drain interval, and the removal of the tail from the highest ID down.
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
        @ClusterConfigProperty(key = "partition.drain.check.interval.ms", value = CHECK_INTERVAL_MS)
    }
)
public class DeletePartitionsTest {

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testShrinkFiveToTwoWithoutWaitingTimes(ClusterInstance cluster) throws Exception {
        String topic = "lifecycle-immediate";
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = producer(cluster, Map.of(ProducerConfig.METADATA_MAX_AGE_CONFIG, 1000))) {
            createTopic(admin, topic, 5, 1, 0, 0);
            produce(producer, topic, range(0, 5), "before", 10);

            decreaseTo(admin, topic, 2);
            List<TopicDescription> observed = new ArrayList<>();
            TestUtils.waitForCondition(() -> {
                TopicDescription description = describe(admin, topic);
                observed.add(description);
                return description.partitions().size() == 2;
            }, WAIT_MS, 50L, () -> "The tail of " + topic + " was not removed");

            // Whatever was removed so far, the retained IDs are a prefix and the kept partitions never drain.
            int previousCount = 5;
            for (TopicDescription description : observed) {
                int count = description.partitions().size();
                assertEquals(range(0, count), partitionIds(description));
                assertTrue(count <= previousCount, "The topic grew from " + previousCount + " to " + count);
                previousCount = count;
                assertEquals(NOT_DRAINING, description.partitions().get(0).drainState());
                assertEquals(NOT_DRAINING, description.partitions().get(1).drainState());
            }

            for (int removed = 2; removed < 5; removed++) {
                waitForLogDirsGone(cluster, topic, removed);
            }
            // The partitions that were kept hold what they held before, and keep working.
            for (int kept = 0; kept < 2; kept++) {
                assertEquals(values("before", kept, 10), consume(cluster, topic, kept, 10));
                assertEquals(10L, produce(producer, topic, kept, "after"));
            }
            assertEquals(List.of(NOT_DRAINING, NOT_DRAINING), drainStates(admin, topic));
            TestUtils.waitForCondition(() -> producer.partitionsFor(topic).size() == 2, WAIT_MS,
                "The producer must see that two partitions are left");
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testShrinkFiveToTwoPassesThroughGracePeriodAndDrainInterval(ClusterInstance cluster) throws Exception {
        String topic = "lifecycle-timed";
        long graceMs = 4000L;
        long timeoutMs = 4000L;
        try (Admin admin = cluster.admin(); Producer<String, String> producer = producer(cluster)) {
            createTopic(admin, topic, 5, 1, graceMs, timeoutMs);
            produce(producer, topic, range(0, 5), "before", 3);

            long requestedAfter = System.currentTimeMillis();
            decreaseTo(admin, topic, 2);
            long acceptedBefore = System.currentTimeMillis();
            List<TopicDescription> observed = new ArrayList<>();
            TestUtils.waitForCondition(() -> {
                TopicDescription description = describe(admin, topic);
                observed.add(description);
                return description.partitions().size() == 2;
            }, WAIT_MS, 50L, () -> "The tail of " + topic + " was not removed");
            long removedBefore = System.currentTimeMillis();

            assertTrue(removedBefore - requestedAfter >= graceMs + timeoutMs,
                "The tail was removed after " + (removedBefore - requestedAfter) + " ms, before both intervals had passed");

            for (int tail = 2; tail < 5; tail++) {
                List<PartitionDrainState> steps = new ArrayList<>();
                long plannedFenceMs = -1L;
                long recordedFenceMs = -1L;
                for (TopicDescription description : observed) {
                    if (description.partitions().size() <= tail) {
                        continue;
                    }
                    TopicPartitionInfo info = description.partitions().get(tail);
                    PartitionDrainState state = info.drainState();
                    if (steps.isEmpty() || steps.get(steps.size() - 1) != state) {
                        steps.add(state);
                    }
                    if (state == NOT_DRAINING) {
                        // The broker that answered had not applied the request yet.
                        assertEquals(OptionalLong.empty(), info.drainWriteFenceMs());
                        continue;
                    }
                    long fenceMs = info.drainWriteFenceMs().orElseThrow();
                    long deadlineMs = info.drainDeadlineMs().orElseThrow();
                    // The drain interval always follows the write fence in full.
                    assertEquals(timeoutMs, deadlineMs - fenceMs, "Partition " + tail + " in " + state);
                    if (state == WRITE_GRACE) {
                        assertTrue(fenceMs >= requestedAfter + graceMs && fenceMs <= acceptedBefore + graceMs,
                            "The planned write fence " + fenceMs + " of partition " + tail + " is not the acceptance time plus the grace period");
                        plannedFenceMs = fenceMs;
                    } else {
                        // Once the fence is recorded, its time does not change any more.
                        assertTrue(fenceMs >= plannedFenceMs, "The write fence of partition " + tail + " was recorded early");
                        if (recordedFenceMs != -1L) {
                            assertEquals(recordedFenceMs, fenceMs, "Partition " + tail + " in " + state);
                        }
                        recordedFenceMs = fenceMs;
                    }
                }
                for (int i = 1; i < steps.size(); i++) {
                    assertTrue(steps.get(i).ordinal() > steps.get(i - 1).ordinal(),
                        "Partition " + tail + " went backwards: " + steps);
                }
                assertTrue(steps.contains(WRITE_GRACE) && steps.contains(CONFIRMED),
                    "Partition " + tail + " must be seen in its grace period and waiting for its deadline: " + steps);
            }
            for (TopicDescription description : observed) {
                assertEquals(range(0, description.partitions().size()), partitionIds(description));
                for (int kept = 0; kept < 2; kept++) {
                    TopicPartitionInfo info = description.partitions().get(kept);
                    assertFalse(info.isDraining());
                    assertEquals(OptionalLong.empty(), info.drainWriteFenceMs());
                    assertEquals(OptionalLong.empty(), info.drainDeadlineMs());
                }
            }
            for (int removed = 2; removed < 5; removed++) {
                waitForLogDirsGone(cluster, topic, removed);
            }
            assertEquals(values("before", 0, 3), consume(cluster, topic, 0, 3));
            assertEquals(values("before", 1, 3), consume(cluster, topic, 1, 3));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testDrainStateAndTimesAreDescribedWhileWaiting(ClusterInstance cluster) throws Exception {
        String grace = "describe-grace";
        String confirmed = "describe-confirmed";
        try (Admin admin = cluster.admin()) {
            createTopic(admin, grace, 3, 1, 600000L, 1200000L);
            createTopic(admin, confirmed, 3, 1, 0L, 1200000L);

            long requestedAfter = System.currentTimeMillis();
            admin.deletePartitions(Map.of(
                grace, PartitionsToDelete.decreaseTo(1),
                confirmed, PartitionsToDelete.decreaseTo(2))).all().get(30, TimeUnit.SECONDS);
            long acceptedBefore = System.currentTimeMillis();

            waitForDrainStates(admin, grace, NOT_DRAINING, WRITE_GRACE, WRITE_GRACE);
            for (int tail = 1; tail < 3; tail++) {
                TopicPartitionInfo info = partition(admin, grace, tail);
                assertTrue(info.isDraining());
                long fenceMs = info.drainWriteFenceMs().orElseThrow();
                assertTrue(fenceMs >= requestedAfter + 600000L && fenceMs <= acceptedBefore + 600000L, "Write fence " + fenceMs);
                assertEquals(fenceMs + 1200000L, info.drainDeadlineMs().orElseThrow());
            }

            // Without a grace period the writes are fenced by the request itself, and the leader confirms. The
            // partition then waits for its deadline.
            waitForDrainStates(admin, confirmed, NOT_DRAINING, NOT_DRAINING, CONFIRMED);
            TopicPartitionInfo info = partition(admin, confirmed, 2);
            long fenceMs = info.drainWriteFenceMs().orElseThrow();
            assertTrue(fenceMs >= requestedAfter && fenceMs <= acceptedBefore, "Write fence " + fenceMs);
            assertEquals(fenceMs + 1200000L, info.drainDeadlineMs().orElseThrow());

            // A description by topic ID comes from the Metadata API, which only says that a partition is draining.
            Uuid topicId = describe(admin, confirmed).topicId();
            TopicDescription byId = admin.describeTopics(TopicCollection.ofTopicIds(List.of(topicId))).allTopicIds()
                .get(30, TimeUnit.SECONDS).get(topicId);
            assertEquals(List.of(NOT_DRAINING, NOT_DRAINING, UNKNOWN),
                byId.partitions().stream().map(TopicPartitionInfo::drainState).toList());
            assertTrue(byId.partitions().get(2).isDraining());
            assertEquals(OptionalLong.empty(), byId.partitions().get(2).drainWriteFenceMs());
            assertEquals(OptionalLong.empty(), byId.partitions().get(2).drainDeadlineMs());

            // A description that is fetched one partition at a time carries the same drain state on every page.
            for (String topic : List.of(grace, confirmed)) {
                TopicDescription paged = admin.describeTopics(TopicCollection.ofTopicNames(List.of(topic)),
                    new DescribeTopicsOptions().partitionSizeLimitPerResponse(1)).allTopicNames().get(30, TimeUnit.SECONDS).get(topic);
                assertEquals(describe(admin, topic).partitions(), paged.partitions(), topic);
            }

            // Nothing is removed while the deadlines are far away.
            assertEquals(3, partitionCount(admin, grace));
            assertEquals(3, partitionCount(admin, confirmed));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testOlderRequestVersionsListDrainingPartitionsWithoutTheirDrainState(ClusterInstance cluster) throws Exception {
        String topic = "describe-versions";
        try (Admin admin = cluster.admin()) {
            createTopic(admin, topic, 4, 1, 600000L, 600000L);
            decreaseTo(admin, topic, 2);
            waitForDrainingFrom(admin, topic, 2);
            int port = cluster.brokerBoundPorts().get(0);

            // Every version of the Metadata response lists the draining partitions, so that consumers of any
            // version keep reading them. Only version 14 says that they are draining.
            for (short version : List.of((short) 13, (short) 14)) {
                MetadataResponse response = IntegrationTestUtils.connectAndReceive(
                    new MetadataRequest.Builder(List.of(topic), false, version).build(version), port);
                List<MetadataResponsePartition> partitions = new ArrayList<>(response.data().topics().find(topic).partitions());
                partitions.sort(Comparator.comparingInt(MetadataResponsePartition::partitionIndex));
                assertEquals(range(0, 4), partitions.stream().map(MetadataResponsePartition::partitionIndex).toList());
                assertTrue(partitions.stream().allMatch(partition -> partition.leaderId() >= 0));
                assertEquals(version >= 14 ? List.of(false, false, true, true) : List.of(false, false, false, false),
                    partitions.stream().map(MetadataResponsePartition::isDraining).toList(), "Metadata version " + version);
            }

            // DescribeTopicPartitions reports the step of the drain and its times from version 1.
            for (short version : List.of((short) 0, (short) 1)) {
                DescribeTopicPartitionsResponse response = IntegrationTestUtils.connectAndReceive(
                    new DescribeTopicPartitionsRequest.Builder(List.of(topic)).build(version), port);
                List<DescribeTopicPartitionsResponsePartition> partitions =
                    new ArrayList<>(response.data().topics().iterator().next().partitions());
                partitions.sort(Comparator.comparingInt(DescribeTopicPartitionsResponsePartition::partitionIndex));
                assertEquals(range(0, 4), partitions.stream().map(DescribeTopicPartitionsResponsePartition::partitionIndex).toList());
                assertEquals(version >= 1 ? List.of((byte) 0, (byte) 0, (byte) 1, (byte) 1) : List.of((byte) 0, (byte) 0, (byte) 0, (byte) 0),
                    partitions.stream().map(DescribeTopicPartitionsResponsePartition::drainState).toList(), "DescribeTopicPartitions version " + version);
                for (DescribeTopicPartitionsResponsePartition partition : partitions) {
                    boolean reported = version >= 1 && partition.partitionIndex() >= 2;
                    assertEquals(reported, partition.drainWriteFenceMs() > 0, "Partition " + partition.partitionIndex() + " at version " + version);
                    assertEquals(reported, partition.drainDeadlineMs() > 0, "Partition " + partition.partitionIndex() + " at version " + version);
                    if (!reported) {
                        assertEquals(-1L, partition.drainWriteFenceMs());
                        assertEquals(-1L, partition.drainDeadlineMs());
                    }
                }
            }
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testWritesAreAcceptedDuringGracePeriodAndRejectedOnceFenced(ClusterInstance cluster) throws Exception {
        String topic = "lifecycle-write-fence";
        try (Admin admin = cluster.admin();
             Producer<String, String> writer = producer(cluster);
             Producer<String, String> unaware = unawareProducer(cluster);
             Producer<String, String> late = producer(cluster, Map.of(
                 ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 6000,
                 ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000))) {
            createTopic(admin, topic, 3, 1, 8000L, 600000L);
            // The first producer retries until the new leader takes writes. The second one does not retry.
            assertEquals(0L, produce(writer, topic, 2, "active"));
            assertEquals(1L, produce(unaware, topic, 2, "active-unaware"));

            decreaseTo(admin, topic, 2);
            waitForDrainState(admin, topic, 2, WRITE_GRACE);
            // Metadata reports the drain, and the partition takes writes as before.
            assertEquals(2L, produce(unaware, topic, 2, "grace-0"));
            assertEquals(3L, produce(unaware, topic, 2, "grace-1"));
            assertEquals(4L, endOffset(admin, topic, 2));

            waitForDrainState(admin, topic, 2, WRITES_FENCED, CONFIRMED);
            // The leader installs the fence when it applies the record. The first write after that is rejected
            // with the error that makes a producer look for the partition's leader again.
            Throwable rejection = null;
            for (int attempt = 0; attempt < 50 && rejection == null; attempt++) {
                try {
                    produce(unaware, topic, 2, "fenced-" + attempt);
                    Thread.sleep(100);
                } catch (ExecutionException e) {
                    rejection = e.getCause();
                }
            }
            assertInstanceOf(NotLeaderOrFollowerException.class, rejection);
            long fencedEndOffset = endOffset(admin, topic, 2);

            // The rejection made the producer refresh its metadata. It no longer routes records to the partition,
            // but a record that names the partition is still sent there, and the leader rejects it. The producer
            // does not wait for metadata that lists the partition, which would take max.block.ms.
            TestUtils.waitForCondition(() -> unaware.partitionsFor(topic).size() == 2, WAIT_MS,
                "The rejected producer must refresh its metadata");
            ExecutionException unawareFailure = assertThrows(ExecutionException.class,
                () -> unaware.send(new ProducerRecord<>(topic, 2, "key", "explicit")).get(60, TimeUnit.SECONDS));
            assertInstanceOf(NotLeaderOrFollowerException.class, unawareFailure.getCause(),
                "Unexpected failure for a fenced partition");
            // A producer that learns of the topic now behaves the same. It retries, so it gives up when its
            // delivery timeout expires.
            ExecutionException lateFailure = assertThrows(ExecutionException.class,
                () -> late.send(new ProducerRecord<>(topic, 2, "key", "explicit")).get(60, TimeUnit.SECONDS));
            assertTrue(lateFailure.getCause() instanceof TimeoutException || lateFailure.getCause() instanceof NotLeaderOrFollowerException,
                "Unexpected failure for a fenced partition: " + lateFailure.getCause());
            assertFalse(String.valueOf(lateFailure.getCause().getMessage()).contains("not present in metadata"),
                "The producer must not wait for metadata of a draining partition: " + lateFailure.getCause());
            assertEquals(2, late.partitionsFor(topic).size());
            assertEquals(fencedEndOffset, endOffset(admin, topic, 2), "Nothing may be appended once writes are fenced");
            // The partitions that are kept are not affected, and the fenced one can still be read.
            assertEquals(0L, produce(late, topic, 0, "kept"));
            List<String> readable = consume(cluster, topic, 2, (int) fencedEndOffset);
            assertEquals(List.of("active", "active-unaware", "grace-0", "grace-1"), readable.subList(0, 4));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testDrainingPartitionsStayReadableInEveryStep(ClusterInstance cluster) throws Exception {
        String grace = "readable-grace";
        String fenced = "readable-fenced";
        String confirmed = "readable-confirmed";
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = producer(cluster);
             Producer<String, String> transactional = producer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "readable-transaction"))) {
            createTopic(admin, grace, 2, 1, 600000L, 0L);
            createTopic(admin, fenced, 2, 1, 0L, 0L);
            createTopic(admin, confirmed, 2, 1, 0L, 600000L);
            for (String topic : List.of(grace, fenced, confirmed)) {
                produce(producer, topic, List.of(1), "tail", 5);
            }
            // An open transaction keeps the leader from confirming, so the partition stays fenced.
            transactional.initTransactions();
            transactional.beginTransaction();
            transactional.send(new ProducerRecord<>(fenced, 1, "key", "open")).get(30, TimeUnit.SECONDS);

            admin.deletePartitions(Map.of(
                grace, PartitionsToDelete.decreaseTo(1),
                fenced, PartitionsToDelete.decreaseTo(1),
                confirmed, PartitionsToDelete.decreaseTo(1))).all().get(30, TimeUnit.SECONDS);
            waitForDrainState(admin, grace, 1, WRITE_GRACE);
            waitForDrainState(admin, confirmed, 1, CONFIRMED);
            waitForDrainState(admin, fenced, 1, WRITES_FENCED);

            for (String topic : List.of(grace, fenced, confirmed)) {
                assertEquals(values("tail", 1, 5), consume(cluster, topic, 1, 5), topic);
                assertEquals(0L, beginningOffset(admin, topic, 1), topic);
            }
            assertEquals(5L, endOffset(admin, grace, 1));
            assertEquals(5L, endOffset(admin, confirmed, 1));
            assertEquals(6L, endOffset(admin, fenced, 1));

            // A consumer that does not wait for transactions reads the record of the open one as well.
            try (Consumer<String, String> uncommitted = consumer(cluster, Map.of(
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_uncommitted"))) {
                TopicPartition tail = new TopicPartition(fenced, 1);
                uncommitted.assign(List.of(tail));
                uncommitted.seekToBeginning(List.of(tail));
                List<String> read = new ArrayList<>();
                TestUtils.waitForCondition(() -> {
                    uncommitted.poll(Duration.ofMillis(200)).forEach(record -> read.add(record.value()));
                    return read.size() >= 6;
                }, WAIT_MS, () -> "Expected six records in the fenced partition but read " + read);
                assertEquals("open", read.get(5));
            }
            assertEquals(WRITES_FENCED, partition(admin, fenced, 1).drainState());

            // Once the transaction ends, the partition is confirmed, sealed and removed.
            transactional.commitTransaction();
            waitForPartitionCount(admin, fenced, 1);
            assertEquals(2, partitionCount(admin, grace));
            assertEquals(2, partitionCount(admin, confirmed));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testZeroDrainIntervalStillWaitsForOpenTransaction(ClusterInstance cluster) throws Exception {
        String blocked = "zero-interval-blocked";
        String control = "zero-interval-control";
        try (Admin admin = cluster.admin();
             Producer<String, String> transactional = producer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "zero-interval-transaction"))) {
            createTopic(admin, blocked, 3, 1, 0L, 0L);
            createTopic(admin, control, 3, 1, 0L, 0L);
            transactional.initTransactions();
            transactional.beginTransaction();
            transactional.send(new ProducerRecord<>(blocked, 2, "key", "unresolved")).get(30, TimeUnit.SECONDS);

            admin.deletePartitions(Map.of(
                blocked, PartitionsToDelete.decreaseTo(1),
                control, PartitionsToDelete.decreaseTo(1))).all().get(30, TimeUnit.SECONDS);
            // The control topic shows that removals are being processed.
            waitForPartitionCount(admin, control, 1);
            // The highest partition waits for its transaction. The one below it is safe by itself, but is not
            // removed around it.
            waitForDrainStates(admin, blocked, NOT_DRAINING, CONFIRMED, WRITES_FENCED);
            long deadlineMs = partition(admin, blocked, 2).drainDeadlineMs().orElseThrow();
            assertTrue(deadlineMs <= System.currentTimeMillis(), "The deadline must have passed");

            transactional.abortTransaction();
            waitForPartitionCount(admin, blocked, 1);
            transactional.beginTransaction();
            transactional.send(new ProducerRecord<>(blocked, 0, "key", "after")).get(30, TimeUnit.SECONDS);
            transactional.commitTransaction();
            assertEquals(List.of("after"), consume(cluster, blocked, 0, 1));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testSeveralTopicsInOneRequestSucceedAndFailIndependently(ClusterInstance cluster) throws Exception {
        try (Admin admin = cluster.admin(); Producer<String, String> producer = producer(cluster)) {
            createTopic(admin, "several-a", 4, 1, 0L, 0L);
            createTopic(admin, "several-b", 3, 1, 0L, 0L);
            createTopic(admin, "several-c", 2, 1, 0L, 0L);
            createTopic(admin, "several-invalid", 2, 1, 0L, 0L);
            produce(producer, "several-a", range(0, 4), "a", 2);
            produce(producer, "several-b", range(0, 3), "b", 2);

            Map<String, PartitionsToDelete> request = new HashMap<>();
            request.put("several-a", PartitionsToDelete.decreaseTo(1));
            request.put("several-b", PartitionsToDelete.decreaseTo(2));
            request.put("several-c", PartitionsToDelete.decreaseTo(1));
            request.put("several-invalid", PartitionsToDelete.decreaseTo(2));
            request.put("several-unknown", PartitionsToDelete.decreaseTo(1));
            DeletePartitionsResult result = admin.deletePartitions(request);
            result.values().get("several-a").get(30, TimeUnit.SECONDS);
            result.values().get("several-b").get(30, TimeUnit.SECONDS);
            result.values().get("several-c").get(30, TimeUnit.SECONDS);
            assertFails(InvalidPartitionsException.class, result.values().get("several-invalid"));
            assertFails(UnknownTopicOrPartitionException.class, result.values().get("several-unknown"));
            assertThrows(ExecutionException.class, () -> result.all().get(30, TimeUnit.SECONDS));

            waitForPartitionCount(admin, "several-a", 1);
            waitForPartitionCount(admin, "several-b", 2);
            waitForPartitionCount(admin, "several-c", 1);
            assertEquals(List.of(NOT_DRAINING, NOT_DRAINING), drainStates(admin, "several-invalid"));
            assertEquals(values("a", 0, 2), consume(cluster, "several-a", 0, 2));
            assertEquals(values("b", 1, 2), consume(cluster, "several-b", 1, 2));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testExtendedDrainGivesAddedPartitionsTheirOwnTimes(ClusterInstance cluster) throws Exception {
        String topic = "lifecycle-extended";
        String control = "lifecycle-extended-control";
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        try (Admin admin = cluster.admin(); Producer<String, String> producer = producer(cluster)) {
            createTopic(admin, topic, 6, 1, 0L, 900000L);
            produce(producer, topic, range(0, 6), "before", 2);

            decreaseTo(admin, topic, 4);
            waitForDrainStates(admin, topic, NOT_DRAINING, NOT_DRAINING, NOT_DRAINING, NOT_DRAINING, CONFIRMED, CONFIRMED);
            long firstFenceMs = partition(admin, topic, 5).drainWriteFenceMs().orElseThrow();
            long firstDeadlineMs = partition(admin, topic, 5).drainDeadlineMs().orElseThrow();
            assertEquals(firstFenceMs + 900000L, firstDeadlineMs);
            assertEquals(firstDeadlineMs, partition(admin, topic, 4).drainDeadlineMs().orElseThrow());

            // The topic's drain interval is changed and the drain is extended to two more partitions.
            admin.incrementalAlterConfigs(Map.of(resource, List.of(new AlterConfigOp(
                new ConfigEntry(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0"), AlterConfigOp.OpType.SET))))
                .all().get(30, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> "0".equals(admin.describeConfigs(List.of(resource)).all()
                    .get(30, TimeUnit.SECONDS).get(resource).get(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG).value()),
                WAIT_MS, "The drain interval of the topic was not changed");
            long extendedAfter = System.currentTimeMillis();
            decreaseTo(admin, topic, 2);
            waitForDrainStates(admin, topic, NOT_DRAINING, NOT_DRAINING, CONFIRMED, CONFIRMED, CONFIRMED, CONFIRMED);

            // The partitions that were already draining keep the times they were given.
            for (int first = 4; first < 6; first++) {
                assertEquals(firstFenceMs, partition(admin, topic, first).drainWriteFenceMs().orElseThrow());
                assertEquals(firstDeadlineMs, partition(admin, topic, first).drainDeadlineMs().orElseThrow());
            }
            // The added partitions have their own: the new interval, counted from the second request.
            for (int added = 2; added < 4; added++) {
                TopicPartitionInfo info = partition(admin, topic, added);
                assertTrue(info.drainWriteFenceMs().orElseThrow() >= extendedAfter);
                assertEquals(info.drainWriteFenceMs().orElseThrow(), info.drainDeadlineMs().orElseThrow());
            }

            // Their deadline has passed and their leader has confirmed, but they are below partitions whose
            // deadline is far away. Removal starts at the highest ID, so they wait.
            // A second topic that is drained and removed meanwhile shows that the periodic check has run.
            createTopic(admin, control, 2, 1, 0L, 0L);
            decreaseTo(admin, control, 1);
            waitForPartitionCount(admin, control, 1);
            assertEquals(List.of(NOT_DRAINING, NOT_DRAINING, CONFIRMED, CONFIRMED, CONFIRMED, CONFIRMED), drainStates(admin, topic));
            assertEquals(values("before", 3, 2), consume(cluster, topic, 3, 2));

            // Starting the drain of the whole tail again with the new interval removes it.
            increaseTo(admin, topic, 6);
            waitForActive(admin, topic, 6);
            decreaseTo(admin, topic, 2);
            waitForPartitionCount(admin, topic, 2);
            assertEquals(values("before", 1, 2), consume(cluster, topic, 1, 2));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testTopicDeletionDuringDrainLeavesNothingBehind(ClusterInstance cluster) throws Exception {
        String topic = "lifecycle-topic-deletion";
        try (Admin admin = cluster.admin(); Producer<String, String> producer = producer(cluster)) {
            createTopic(admin, topic, 4, 1, 0L, 600000L);
            produce(producer, topic, range(0, 4), "first", 2);
            decreaseTo(admin, topic, 3);
            waitForDrainState(admin, topic, 3, CONFIRMED);
            // The second request adds partitions that are still in their grace period.
            admin.incrementalAlterConfigs(Map.of(new ConfigResource(ConfigResource.Type.TOPIC, topic), List.of(new AlterConfigOp(
                new ConfigEntry(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "600000"), AlterConfigOp.OpType.SET))))
                .all().get(30, TimeUnit.SECONDS);
            cluster.ensureConsistentMetadata();
            decreaseTo(admin, topic, 1);
            waitForDrainStates(admin, topic, NOT_DRAINING, WRITE_GRACE, WRITE_GRACE, CONFIRMED);

            admin.deleteTopics(List.of(topic)).all().get(30, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> {
                try {
                    describe(admin, topic);
                    return false;
                } catch (ExecutionException e) {
                    return e.getCause() instanceof UnknownTopicOrPartitionException;
                }
            }, WAIT_MS, "The topic must be deleted while its partitions are draining");
            for (int removed = 0; removed < 4; removed++) {
                waitForLogDirsGone(cluster, topic, removed);
            }

            // A topic that reuses the name is not draining, starts empty, and can be shrunk like any other. That
            // removal also shows that the controller's periodic check survived the drains of the deleted topic.
            createTopic(admin, topic, 3, 1, 0L, 0L);
            assertEquals(List.of(NOT_DRAINING, NOT_DRAINING, NOT_DRAINING), drainStates(admin, topic));
            assertEquals(0L, produce(producer, topic, 2, "second"));
            assertEquals(List.of("second"), consume(cluster, topic, 2, 1));
            decreaseTo(admin, topic, 2);
            waitForPartitionCount(admin, topic, 2);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, brokers = 3)
    @Timeout(240)
    public void testRemovalWithThreeReplicasCleansUpEveryBroker(ClusterInstance cluster) throws Exception {
        String topic = "lifecycle-replicated";
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = producer(cluster, Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
            createTopic(admin, topic, 4, 3, 0L, 0L);
            produce(producer, topic, range(0, 4), "before", 20);
            for (int id = 0; id < 4; id++) {
                for (int brokerId : cluster.brokerIds()) {
                    assertTrue(hasLogDir(cluster, brokerId, topic, id));
                }
            }

            decreaseTo(admin, topic, 2);
            waitForDrainingFrom(admin, topic, 2);
            waitForPartitionCount(admin, topic, 2);
            waitForLogDirsGone(cluster, topic, 2);
            waitForLogDirsGone(cluster, topic, 3);

            for (int kept = 0; kept < 2; kept++) {
                TopicPartitionInfo info = partition(admin, topic, kept);
                assertEquals(3, info.replicas().size());
                assertEquals(3, info.isr().size());
                assertEquals(values("before", kept, 20), consume(cluster, topic, kept, 20));
            }
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, serverProperties = {
        @ClusterConfigProperty(key = "partition.drain.write.grace.ms", value = "0"),
        @ClusterConfigProperty(key = "partition.drain.timeout.ms", value = "0")
    })
    @Timeout(240)
    public void testBrokerLevelDefaultsApplyToTopicsWithoutOverride(ClusterInstance cluster) throws Exception {
        String inherits = "defaults-inherited";
        String overrides = "defaults-overridden";
        try (Admin admin = cluster.admin()) {
            createTopic(admin, new NewTopic(inherits, 3, (short) 1));
            createTopic(admin, new NewTopic(overrides, 3, (short) 1).configs(Map.of(
                TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "300000",
                TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "400000")));

            // The topic configuration reports the default of the cluster for a topic that sets nothing.
            ConfigResource inheritsResource = new ConfigResource(ConfigResource.Type.TOPIC, inherits);
            ConfigResource overridesResource = new ConfigResource(ConfigResource.Type.TOPIC, overrides);
            Map<ConfigResource, Config> configs = admin.describeConfigs(List.of(inheritsResource, overridesResource))
                .all().get(30, TimeUnit.SECONDS);
            ConfigEntry inheritedGrace = configs.get(inheritsResource).get(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG);
            assertEquals("0", inheritedGrace.value());
            assertFalse(inheritedGrace.source() == ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG);
            assertEquals("0", configs.get(inheritsResource).get(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG).value());
            ConfigEntry ownGrace = configs.get(overridesResource).get(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG);
            assertEquals("300000", ownGrace.value());
            assertEquals(ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG, ownGrace.source());

            long requestedAfter = System.currentTimeMillis();
            admin.deletePartitions(Map.of(
                inherits, PartitionsToDelete.decreaseTo(1),
                overrides, PartitionsToDelete.decreaseTo(1))).all().get(30, TimeUnit.SECONDS);
            waitForPartitionCount(admin, inherits, 1);

            // The topic's own settings take precedence over the defaults of the cluster.
            waitForDrainStates(admin, overrides, NOT_DRAINING, WRITE_GRACE, WRITE_GRACE);
            TopicPartitionInfo info = partition(admin, overrides, 2);
            assertTrue(info.drainWriteFenceMs().orElseThrow() >= requestedAfter + 300000L);
            assertEquals(info.drainWriteFenceMs().orElseThrow() + 400000L, info.drainDeadlineMs().orElseThrow());
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testDynamicClusterDefaultAppliesToLaterRequests(ClusterInstance cluster) throws Exception {
        String before = "dynamic-default-before";
        String after = "dynamic-default-after";
        ConfigResource clusterDefault = new ConfigResource(ConfigResource.Type.BROKER, "");
        try (Admin admin = cluster.admin()) {
            createTopic(admin, new NewTopic(before, 2, (short) 1));
            createTopic(admin, new NewTopic(after, 2, (short) 1));

            // With the built-in defaults the partition is given ten minutes of writes and an hour to be read.
            long requestedAfter = System.currentTimeMillis();
            decreaseTo(admin, before, 1);
            TopicPartitionInfo info = waitForDrainState(admin, before, 1, WRITE_GRACE);
            long fenceMs = info.drainWriteFenceMs().orElseThrow();
            assertTrue(fenceMs >= requestedAfter + TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_DEFAULT);
            assertEquals(fenceMs + TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_DEFAULT, info.drainDeadlineMs().orElseThrow());

            admin.incrementalAlterConfigs(Map.of(clusterDefault, List.of(
                new AlterConfigOp(new ConfigEntry("partition.drain.write.grace.ms", "0"), AlterConfigOp.OpType.SET),
                new AlterConfigOp(new ConfigEntry("partition.drain.timeout.ms", "0"), AlterConfigOp.OpType.SET))))
                .all().get(30, TimeUnit.SECONDS);
            cluster.ensureConsistentMetadata();

            // The new defaults apply to a request that is accepted afterwards. The drain that is already
            // recorded keeps its times.
            decreaseTo(admin, after, 1);
            waitForPartitionCount(admin, after, 1);
            TopicPartitionInfo unchanged = partition(admin, before, 1);
            assertEquals(WRITE_GRACE, unchanged.drainState());
            assertEquals(fenceMs, unchanged.drainWriteFenceMs().orElseThrow());
        }
    }
}
