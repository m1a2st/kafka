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
package org.apache.kafka.clients;

import kafka.server.BrokerServer;
import kafka.server.ControllerServer;
import kafka.server.KafkaBroker;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DeletePartitionsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.PartitionsToDelete;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.PartitionDrainState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.ProduceResponse;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.image.LocalReplicaChanges.WriteState;
import org.apache.kafka.image.TopicImage;
import org.apache.kafka.metadata.KRaftMetadataCache;
import org.apache.kafka.server.IntegrationTestUtils;
import org.apache.kafka.server.PartitionDrainConfirmationManager;
import org.apache.kafka.test.TestUtils;

import java.io.File;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Helpers shared by the integration tests of partition deletion.
 * <p>
 * A drain is asynchronous: the controller answers a request once it has committed the change, and the broker
 * that serves the next request applies it a moment later. The helpers here therefore wait for what a test
 * expects to see instead of reading the state once.
 */
public final class PartitionDeletionTestUtils {
    /**
     * The interval of the controller's periodic check that the tests configure, in milliseconds.
     */
    public static final String CHECK_INTERVAL_MS = "200";

    /**
     * How long to wait for a step of a drain. A removal without waiting times takes around five seconds: the
     * leader evaluates its draining partitions every two seconds, once for the confirmation and once for the
     * final offset.
     */
    public static final long WAIT_MS = 90000L;

    private static final long CALL_TIMEOUT_SECONDS = 30L;

    private PartitionDeletionTestUtils() {
    }

    // ---------------------------------------------------------------------------------------------------------
    // Topics
    // ---------------------------------------------------------------------------------------------------------

    public static Map<String, String> drainConfigs(long writeGraceMs, long drainTimeoutMs) {
        Map<String, String> configs = new HashMap<>();
        configs.put(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, Long.toString(writeGraceMs));
        configs.put(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, Long.toString(drainTimeoutMs));
        return configs;
    }

    /**
     * Create a topic whose drains have the given write grace period and drain interval.
     */
    public static void createTopic(Admin admin, String topic, int partitions, int replicationFactor,
                                   long writeGraceMs, long drainTimeoutMs) throws Exception {
        createTopic(admin, new NewTopic(topic, partitions, (short) replicationFactor)
            .configs(drainConfigs(writeGraceMs, drainTimeoutMs)));
    }

    /**
     * Create a topic with the given replica assignment whose drains have the given write grace period and
     * drain interval.
     */
    public static void createTopic(Admin admin, String topic, Map<Integer, List<Integer>> assignment,
                                   long writeGraceMs, long drainTimeoutMs) throws Exception {
        createTopic(admin, new NewTopic(topic, assignment).configs(drainConfigs(writeGraceMs, drainTimeoutMs)));
    }

    public static void createTopic(Admin admin, NewTopic topic) throws Exception {
        admin.createTopics(List.of(topic)).all().get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        int partitions = topic.replicasAssignments() != null ? topic.replicasAssignments().size() : topic.numPartitions();
        TestUtils.waitForCondition(() -> {
            TopicDescription description = describe(admin, topic.name());
            return description.partitions().size() == partitions &&
                description.partitions().stream().allMatch(partition -> partition.leader() != null);
        }, WAIT_MS, "Topic " + topic.name() + " was not created with " + partitions + " partitions");
    }

    public static TopicDescription describe(Admin admin, String topic) throws Exception {
        return admin.describeTopics(List.of(topic)).allTopicNames().get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS).get(topic);
    }

    public static TopicPartitionInfo partition(Admin admin, String topic, int partition) throws Exception {
        List<TopicPartitionInfo> partitions = describe(admin, topic).partitions();
        assertTrue(partition < partitions.size(), "Topic " + topic + " has no partition " + partition + ": " + partitions);
        TopicPartitionInfo info = partitions.get(partition);
        assertEquals(partition, info.partition());
        return info;
    }

    public static int partitionCount(Admin admin, String topic) throws Exception {
        return describe(admin, topic).partitions().size();
    }

    /**
     * The drain state of every retained partition of the topic, by partition ID.
     */
    public static List<PartitionDrainState> drainStates(Admin admin, String topic) throws Exception {
        return describe(admin, topic).partitions().stream().map(TopicPartitionInfo::drainState).toList();
    }

    public static List<Integer> partitionIds(TopicDescription description) {
        return description.partitions().stream().map(TopicPartitionInfo::partition).toList();
    }

    public static List<Integer> range(int fromInclusive, int toExclusive) {
        return IntStream.range(fromInclusive, toExclusive).boxed().toList();
    }

    // ---------------------------------------------------------------------------------------------------------
    // Requests
    // ---------------------------------------------------------------------------------------------------------

    /**
     * Decrease the topic to the given number of active partitions and wait until the request is accepted.
     */
    public static void decreaseTo(Admin admin, String topic, int count) throws Exception {
        admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(count))).all()
            .get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    public static void validateDecreaseTo(Admin admin, String topic, int count) throws Exception {
        admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(count)),
            new DeletePartitionsOptions().validateOnly(true)).all().get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    /**
     * Increase the topic to the given number of active partitions, reopening and creating partitions as needed.
     */
    public static void increaseTo(Admin admin, String topic, int count) throws Exception {
        admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(count))).all()
            .get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    /**
     * Increase the topic to the given number of active partitions by reopening draining partitions only.
     */
    public static void reopenTo(Admin admin, String topic, int count) throws Exception {
        admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(count, List.of()))).all()
            .get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    /**
     * Assert that the future fails with the given exception and return it.
     */
    public static <T extends Throwable> T assertFails(Class<T> expected, KafkaFuture<?> future) {
        ExecutionException e = assertThrows(ExecutionException.class,
            () -> future.get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        return assertInstanceOf(expected, e.getCause());
    }

    // ---------------------------------------------------------------------------------------------------------
    // Waiting for the steps of a drain
    // ---------------------------------------------------------------------------------------------------------

    public static void waitForPartitionCount(Admin admin, String topic, int expected) throws Exception {
        TestUtils.waitForCondition(() -> partitionCount(admin, topic) == expected, WAIT_MS,
            () -> "Expected " + expected + " retained partitions in " + topic + " but found " + describeQuietly(admin, topic));
    }

    /**
     * Wait until the partition reports one of the given drain states and return its description.
     */
    public static TopicPartitionInfo waitForDrainState(Admin admin, String topic, int partition,
                                                       PartitionDrainState... states) throws Exception {
        Set<PartitionDrainState> expected = Set.of(states);
        TopicPartitionInfo[] found = new TopicPartitionInfo[1];
        TestUtils.waitForCondition(() -> {
            List<TopicPartitionInfo> partitions = describe(admin, topic).partitions();
            if (partition >= partitions.size() || !expected.contains(partitions.get(partition).drainState())) {
                return false;
            }
            found[0] = partitions.get(partition);
            return true;
        }, WAIT_MS, () -> "Expected " + topic + "-" + partition + " in one of " + expected + " but found " +
            describeQuietly(admin, topic));
        return found[0];
    }

    /**
     * Wait until the drain states of the topic's retained partitions are exactly the given ones, by partition ID.
     */
    public static void waitForDrainStates(Admin admin, String topic, PartitionDrainState... states) throws Exception {
        List<PartitionDrainState> expected = Arrays.asList(states);
        TestUtils.waitForCondition(() -> drainStates(admin, topic).equals(expected), WAIT_MS,
            () -> "Expected the partitions of " + topic + " in " + expected + " but found " + describeQuietly(admin, topic));
    }

    /**
     * Wait until the partitions from the given ID to the last retained one are draining.
     */
    public static void waitForDrainingFrom(Admin admin, String topic, int firstDraining) throws Exception {
        TestUtils.waitForCondition(() -> {
            List<TopicPartitionInfo> partitions = describe(admin, topic).partitions();
            return partitions.size() > firstDraining && partitions.stream()
                .allMatch(partition -> partition.isDraining() == (partition.partition() >= firstDraining));
        }, WAIT_MS, () -> "Expected the partitions of " + topic + " from " + firstDraining + " to drain but found " +
            describeQuietly(admin, topic));
    }

    /**
     * Wait until the topic has the given number of partitions and none of them is draining.
     */
    public static void waitForActive(Admin admin, String topic, int count) throws Exception {
        TestUtils.waitForCondition(() -> {
            List<TopicPartitionInfo> partitions = describe(admin, topic).partitions();
            return partitions.size() == count && partitions.stream().noneMatch(TopicPartitionInfo::isDraining) &&
                partitions.stream().allMatch(partition -> partition.leader() != null);
        }, WAIT_MS, () -> "Expected " + count + " active partitions in " + topic + " but found " + describeQuietly(admin, topic));
    }

    private static String describeQuietly(Admin admin, String topic) {
        try {
            return describe(admin, topic).partitions().stream()
                .map(partition -> partition.partition() + ":" + partition.drainState() +
                    "(leader=" + (partition.leader() == null ? "none" : partition.leader().id()) + ")")
                .collect(Collectors.joining(", ", "[", "]"));
        } catch (Exception e) {
            return "no description: " + e;
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Clients
    // ---------------------------------------------------------------------------------------------------------

    public static Producer<String, String> producer(ClusterInstance cluster, Map<String, Object> overrides) {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 30000);
        config.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 300000);
        config.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        config.putAll(overrides);
        return cluster.producer(config);
    }

    public static Producer<String, String> producer(ClusterInstance cluster) {
        return producer(cluster, Map.of());
    }

    /**
     * A producer that never refreshes its metadata on its own and does not retry, so that it keeps writing to
     * the partition it was given and reports the first error of the broker.
     */
    public static Producer<String, String> unawareProducer(ClusterInstance cluster, Map<String, Object> overrides) {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.METADATA_MAX_AGE_CONFIG, 3600000);
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
        config.put(ProducerConfig.RETRIES_CONFIG, 0);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.putAll(overrides);
        return producer(cluster, config);
    }

    public static Producer<String, String> unawareProducer(ClusterInstance cluster) {
        return unawareProducer(cluster, Map.of());
    }

    public static Consumer<String, String> consumer(ClusterInstance cluster, Map<String, Object> overrides) {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        config.putAll(overrides);
        return cluster.consumer(config);
    }

    /**
     * Write the values to the partition, one record at a time, and return the offset of the last one.
     */
    public static long produce(Producer<String, String> producer, String topic, int partition, String... values)
        throws Exception {
        long offset = -1L;
        for (String value : values) {
            offset = producer.send(new ProducerRecord<>(topic, partition, "key", value))
                .get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS).offset();
        }
        return offset;
    }

    /**
     * Write {@code count} records with the values {@code prefix-partition-i} to each partition.
     */
    public static void produce(Producer<String, String> producer, String topic, List<Integer> partitions, String prefix,
                               int count) throws Exception {
        for (int partition : partitions) {
            for (int i = 0; i < count; i++) {
                producer.send(new ProducerRecord<>(topic, partition, "key", prefix + "-" + partition + "-" + i))
                    .get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
        }
    }

    public static List<String> values(String prefix, int partition, int count) {
        return IntStream.range(0, count).mapToObj(i -> prefix + "-" + partition + "-" + i).toList();
    }

    /**
     * Read the committed records of a partition from its beginning: wait for the expected number and then make
     * sure that nothing else follows.
     */
    public static List<String> consume(ClusterInstance cluster, String topic, int partition, int expected)
        throws Exception {
        try (Consumer<String, String> consumer = consumer(cluster, Map.of())) {
            TopicPartition topicPartition = new TopicPartition(topic, partition);
            consumer.assign(List.of(topicPartition));
            consumer.seekToBeginning(List.of(topicPartition));
            List<String> values = new ArrayList<>();
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> values.add(record.value()));
                return values.size() >= expected;
            }, WAIT_MS, () -> "Expected " + expected + " records in " + topicPartition + " but read " + values);
            // Anything beyond the expected records would show up in one more poll.
            consumer.poll(Duration.ofMillis(500)).forEach(record -> values.add(record.value()));
            assertEquals(expected, values.size(), "Unexpected records in " + topicPartition + ": " + values);
            return values;
        }
    }

    public static ListOffsetsResultInfo latest(Admin admin, String topic, int partition) throws Exception {
        TopicPartition topicPartition = new TopicPartition(topic, partition);
        return admin.listOffsets(Map.of(topicPartition, OffsetSpec.latest())).partitionResult(topicPartition)
            .get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    public static long endOffset(Admin admin, String topic, int partition) throws Exception {
        return latest(admin, topic, partition).offset();
    }

    public static long beginningOffset(Admin admin, String topic, int partition) throws Exception {
        TopicPartition topicPartition = new TopicPartition(topic, partition);
        return admin.listOffsets(Map.of(topicPartition, OffsetSpec.earliest())).partitionResult(topicPartition)
            .get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS).offset();
    }

    public static int leaderEpoch(Admin admin, String topic, int partition) throws Exception {
        return latest(admin, topic, partition).leaderEpoch().orElseThrow();
    }

    public static Map<TopicPartition, OffsetAndMetadata> committedOffsets(Admin admin, String groupId) throws Exception {
        return admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata()
            .get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    /**
     * Wait until a recreated or reopened partition accepts writes again and has the expected end offset.
     */
    public static void waitForEndOffset(Admin admin, String topic, int partition, long expected) throws Exception {
        TestUtils.waitForCondition(() -> endOffset(admin, topic, partition) == expected, WAIT_MS,
            () -> "Expected the end offset " + expected + " in " + topic + "-" + partition);
    }

    // ---------------------------------------------------------------------------------------------------------
    // Brokers and controllers
    // ---------------------------------------------------------------------------------------------------------

    /**
     * Wait until no broker, except the given ones, has a log directory for the partition.
     */
    public static void waitForLogDirsGone(ClusterInstance cluster, String topic, int partition, int... exceptBrokers)
        throws Exception {
        TestUtils.waitForCondition(() -> cluster.brokers().entrySet().stream()
                .filter(entry -> Arrays.stream(exceptBrokers).noneMatch(id -> id == entry.getKey()))
                .allMatch(entry -> entry.getValue().config().logDirs().stream()
                    .noneMatch(logDir -> new File(logDir, topic + "-" + partition).exists())),
            WAIT_MS, "The log directory of " + topic + "-" + partition + " must be deleted");
    }

    public static boolean hasLogDir(ClusterInstance cluster, int brokerId, String topic, int partition) {
        return cluster.brokers().get(brokerId).config().logDirs().stream()
            .anyMatch(logDir -> new File(logDir, topic + "-" + partition).exists());
    }

    /**
     * The topic as the broker's applied metadata describes it, or null if the broker does not know it.
     */
    public static TopicImage topicImage(ClusterInstance cluster, int brokerId, String topic) {
        KafkaBroker broker = cluster.brokers().get(brokerId);
        return ((KRaftMetadataCache) broker.metadataCache()).currentImage().topics().getTopic(topic);
    }

    public static ControllerServer activeController(ClusterInstance cluster) throws Exception {
        ControllerServer[] active = new ControllerServer[1];
        TestUtils.waitForCondition(() -> {
            for (ControllerServer controller : cluster.controllers().values()) {
                if (controller.controller() != null && controller.controller().isActive()) {
                    active[0] = controller;
                    return true;
                }
            }
            return false;
        }, WAIT_MS, "No controller is active");
        return active[0];
    }

    /**
     * Shut down the active controller and wait until another controller has taken over.
     */
    public static void shutdownActiveController(ClusterInstance cluster) throws Exception {
        ControllerServer active = activeController(cluster);
        active.shutdown();
        TestUtils.waitForCondition(() -> cluster.controllers().values().stream()
                .anyMatch(controller -> controller != active && controller.controller().isActive()),
            WAIT_MS, "Another controller must become active");
    }

    /**
     * Stop the broker from confirming and reporting its draining partitions to the controller, as if every such
     * request were lost. A drain led by the broker then stays in the step that needs the leader: fenced without
     * a confirmation, or sealed without a final offset. Restarting the broker restores the reports.
     */
    public static void stopDrainReports(ClusterInstance cluster, int brokerId) throws Exception {
        KafkaBroker broker = cluster.brokers().get(brokerId);
        for (Field field : BrokerServer.class.getDeclaredFields()) {
            if (field.getType() == PartitionDrainConfirmationManager.class) {
                field.setAccessible(true);
                ((PartitionDrainConfirmationManager) field.get(broker)).close();
                return;
            }
        }
        throw new AssertionError("BrokerServer has no PartitionDrainConfirmationManager");
    }

    /**
     * The drain interval of a topic whose tail a test holds in the sealed step with {@link #holdSealed}: long
     * enough for the leader to confirm and for the test to stop its reports before the deadline.
     */
    public static final long SEAL_HOLD_TIMEOUT_MS = 12000L;

    /**
     * Hold a fenced partition in the sealed step. The topic must drain without a grace period and with
     * {@link #SEAL_HOLD_TIMEOUT_MS} as its drain interval. The leader confirms the partition and is then stopped
     * from reporting, so that the controller seals the partition at its deadline and never learns its final
     * offset.
     *
     * @return the ID of the leader whose reports were stopped.
     */
    public static int holdSealed(ClusterInstance cluster, Admin admin, String topic, int partition) throws Exception {
        TopicPartitionInfo confirmed = waitForDrainState(admin, topic, partition, PartitionDrainState.CONFIRMED);
        int leader = confirmed.leader().id();
        stopDrainReports(cluster, leader);
        long remainingMs = confirmed.drainDeadlineMs().orElseThrow() - System.currentTimeMillis();
        assertTrue(remainingMs > 0, "The deadline of " + topic + "-" + partition + " passed " + (-remainingMs) +
            " ms before the reports of its leader could be stopped; the test cannot hold the partition sealed");
        waitForDrainState(admin, topic, partition, PartitionDrainState.SEALED);
        return leader;
    }

    /**
     * Send one record straight to a broker, the way a producer that does not look at the drain state would,
     * and return the broker's answer for the partition.
     */
    public static Errors produceDirectly(ClusterInstance cluster, int brokerId, Uuid topicId, int partition, String value)
        throws Exception {
        MemoryRecords records = MemoryRecords.withRecords(Compression.NONE,
            new SimpleRecord("key".getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8)));
        ProduceRequest request = ProduceRequest.builder(new ProduceRequestData()
            .setTopicData(new ProduceRequestData.TopicProduceDataCollection(List.of(
                new ProduceRequestData.TopicProduceData()
                    .setTopicId(topicId)
                    .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData()
                        .setIndex(partition)
                        .setRecords(records)))).iterator()))
            .setAcks((short) -1)
            .setTimeoutMs(15000)
            .setTransactionalId(null)).build();
        int port = cluster.brokers().get(brokerId).socketServer().boundPort(cluster.clientListener());
        ProduceResponse response = IntegrationTestUtils.connectAndReceive(request, port);
        return Errors.forCode(response.data().responses().iterator().next().partitionResponses().get(0).errorCode());
    }

    /**
     * Send one record straight to the leader of the partition and return the leader's answer.
     */
    public static Errors produceToLeader(ClusterInstance cluster, Admin admin, String topic, int partition, String value)
        throws Exception {
        TopicDescription description = describe(admin, topic);
        return produceDirectly(cluster, description.partitions().get(partition).leader().id(), description.topicId(),
            partition, value);
    }

    /**
     * Wait until the leader of the partition answers a write with the given error. The leader applies a fence,
     * a seal or their removal a moment after its metadata reports it.
     */
    public static void waitForProduceError(ClusterInstance cluster, Admin admin, String topic, int partition, Errors expected)
        throws Exception {
        Errors[] last = new Errors[1];
        TestUtils.waitForCondition(() -> {
            last[0] = produceToLeader(cluster, admin, topic, partition, "probe");
            return last[0] == expected;
        }, WAIT_MS, () -> "Expected a write to " + topic + "-" + partition + " to be answered with " + expected +
            " but it was answered with " + last[0]);
    }

    /**
     * The write state that the broker has installed for its replica of the partition, or null if the broker
     * does not host the partition.
     */
    public static WriteState drainWriteState(ClusterInstance cluster, int brokerId, String topic, int partition) {
        var hosted = cluster.brokers().get(brokerId).replicaManager().onlinePartition(new TopicPartition(topic, partition));
        return hosted.isDefined() ? hosted.get().currentDrainWriteState() : null;
    }

    public static void waitForDrainWriteState(ClusterInstance cluster, int brokerId, String topic, int partition,
                                              WriteState expected) throws Exception {
        TestUtils.waitForCondition(() -> drainWriteState(cluster, brokerId, topic, partition) == expected, WAIT_MS,
            () -> "Expected broker " + brokerId + " to have " + topic + "-" + partition + " in " + expected + " but found " +
                drainWriteState(cluster, brokerId, topic, partition));
    }

    public static void restartBroker(ClusterInstance cluster, int brokerId) {
        cluster.shutdownBroker(brokerId);
        cluster.startBroker(brokerId);
    }
}
