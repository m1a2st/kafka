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
package org.apache.kafka.streams.integration;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ListStreamsGroupOffsetsSpec;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.PartitionsToDelete;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.PartitionDrainState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.server.config.ReplicationConfigs;
import org.apache.kafka.streams.CloseOptions;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.ThreadMetadata;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.integration.utils.EmbeddedKafkaCluster;
import org.apache.kafka.streams.processor.StreamPartitioner;
import org.apache.kafka.test.TestUtils;

import java.io.File;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Helpers shared by the integration tests of Kafka Streams applications whose topics lose partitions.
 * <p>
 * Deleting partitions is asynchronous. The controller answers a request once it has committed the change, and the
 * broker that serves the next request applies it a moment later; the partitions then pass through a write grace
 * period, a write fence, the leader's confirmation, a seal and the report of the final offset before they are
 * removed. The helpers here therefore wait for what a test expects to see instead of reading the state once.
 */
final class PartitionDeletionTestSupport {
    static final String CLASSIC = "classic";
    static final String STREAMS = "streams";

    /**
     * How long to wait for a step of a drain or of the application. A removal without waiting times takes around
     * five seconds, because the leader evaluates its draining partitions every two seconds, once for the
     * confirmation and once for the final offset; the rebalance that follows a removal comes on top of that.
     */
    static final long WAIT_MS = 120000L;

    /**
     * A waiting time that no test is meant to reach: the partitions of a topic that is created with it stay in the
     * step they are in until the test moves them on.
     */
    static final long NEVER_MS = 3600000L;

    private static final long CALL_TIMEOUT_SECONDS = 30L;

    private PartitionDeletionTestSupport() {
    }

    // ---------------------------------------------------------------------------------------------------------
    // Cluster and topics
    // ---------------------------------------------------------------------------------------------------------

    /**
     * Broker and controller properties with which a removal without waiting times completes in a few seconds.
     */
    static Properties brokerConfig() {
        final Properties config = new Properties();
        config.put(ReplicationConfigs.PARTITION_DRAIN_CHECK_INTERVAL_MS_CONFIG, "200");
        return config;
    }

    /**
     * Like {@link #brokerConfig()}, and topics that do not configure their drains, such as the internal topics
     * that an application creates, have neither a write grace period nor a drain interval.
     */
    static Properties brokerConfigWithImmediateDrains() {
        final Properties config = brokerConfig();
        config.put(ReplicationConfigs.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0");
        config.put(ReplicationConfigs.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0");
        return config;
    }

    /**
     * Set the write grace period and the drain interval of an existing topic. They apply to the drains that are
     * requested afterwards.
     */
    static void alterDrainConfigs(final Admin admin, final String topic, final long writeGraceMs, final long drainTimeoutMs)
        throws Exception {
        final List<AlterConfigOp> ops = new ArrayList<>();
        drainConfigs(writeGraceMs, drainTimeoutMs).forEach((name, value) ->
            ops.add(new AlterConfigOp(new ConfigEntry(name, value), AlterConfigOp.OpType.SET)));
        admin.incrementalAlterConfigs(Map.of(new ConfigResource(ConfigResource.Type.TOPIC, topic), ops)).all()
            .get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    static Map<String, String> drainConfigs(final long writeGraceMs, final long drainTimeoutMs) {
        final Map<String, String> configs = new HashMap<>();
        configs.put(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, Long.toString(writeGraceMs));
        configs.put(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, Long.toString(drainTimeoutMs));
        return configs;
    }

    /**
     * Create a topic whose deleted partitions are removed as soon as the cluster can remove them.
     */
    static void createTopic(final EmbeddedKafkaCluster cluster, final String topic, final int partitions) {
        createTopic(cluster, topic, partitions, 0L, 0L);
    }

    /**
     * Create a topic whose drains have the given write grace period and drain interval.
     */
    static void createTopic(final EmbeddedKafkaCluster cluster, final String topic, final int partitions,
                            final long writeGraceMs, final long drainTimeoutMs) {
        cluster.createTopic(topic, partitions, 1, drainConfigs(writeGraceMs, drainTimeoutMs));
    }

    static TopicDescription describe(final Admin admin, final String topic) throws Exception {
        return admin.describeTopics(List.of(topic)).allTopicNames().get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS).get(topic);
    }

    static int partitionCount(final Admin admin, final String topic) throws Exception {
        return describe(admin, topic).partitions().size();
    }

    static List<PartitionDrainState> drainStates(final Admin admin, final String topic) throws Exception {
        return describe(admin, topic).partitions().stream().map(TopicPartitionInfo::drainState).toList();
    }

    static long endOffset(final Admin admin, final String topic, final int partition) throws Exception {
        final TopicPartition topicPartition = new TopicPartition(topic, partition);
        return admin.listOffsets(Map.of(topicPartition, OffsetSpec.latest())).partitionResult(topicPartition)
            .get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS).offset();
    }

    static long beginningOffset(final Admin admin, final String topic, final int partition) throws Exception {
        final TopicPartition topicPartition = new TopicPartition(topic, partition);
        return admin.listOffsets(Map.of(topicPartition, OffsetSpec.earliest())).partitionResult(topicPartition)
            .get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS).offset();
    }

    // ---------------------------------------------------------------------------------------------------------
    // Requests
    // ---------------------------------------------------------------------------------------------------------

    /**
     * Decrease the topic to the given number of active partitions and wait until the request is accepted.
     */
    static void decreaseTo(final Admin admin, final String topic, final int count) throws Exception {
        admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(count))).all()
            .get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    /**
     * Decrease a compacted topic, such as a changelog, to the given number of active partitions.
     */
    static void decreaseCompactedTo(final Admin admin, final String topic, final int count) throws Exception {
        admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(count).allowCompacted(true))).all()
            .get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    /**
     * Increase the topic to the given number of active partitions, reopening and creating partitions as needed.
     */
    static void increaseTo(final Admin admin, final String topic, final int count) throws Exception {
        admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(count))).all()
            .get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    static <T extends Throwable> T assertFails(final Class<T> expected, final KafkaFuture<?> future) {
        final ExecutionException e = assertThrows(ExecutionException.class,
            () -> future.get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        return assertInstanceOf(expected, e.getCause());
    }

    // ---------------------------------------------------------------------------------------------------------
    // Waiting for the steps of a drain
    // ---------------------------------------------------------------------------------------------------------

    /**
     * Wait until the topic retains exactly the given number of partitions, draining ones included.
     */
    static void waitForPartitionCount(final Admin admin, final String topic, final int expected) throws Exception {
        TestUtils.waitForCondition(() -> partitionCount(admin, topic) == expected, WAIT_MS,
            () -> "Expected " + expected + " retained partitions in " + topic + " but found " + describeQuietly(admin, topic));
    }

    /**
     * Wait until the partition reports one of the given drain states and return its description.
     */
    static TopicPartitionInfo waitForDrainState(final Admin admin, final String topic, final int partition,
                                                final PartitionDrainState... states) throws Exception {
        final Set<PartitionDrainState> expected = Set.of(states);
        final TopicPartitionInfo[] found = new TopicPartitionInfo[1];
        TestUtils.waitForCondition(() -> {
            final List<TopicPartitionInfo> partitions = describe(admin, topic).partitions();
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
    static void waitForDrainStates(final Admin admin, final String topic, final PartitionDrainState... states) throws Exception {
        final List<PartitionDrainState> expected = Arrays.asList(states);
        TestUtils.waitForCondition(() -> drainStates(admin, topic).equals(expected), WAIT_MS,
            () -> "Expected the partitions of " + topic + " in " + expected + " but found " + describeQuietly(admin, topic));
    }

    /**
     * Wait until the topic has the given number of partitions and none of them is draining.
     */
    static void waitForActive(final Admin admin, final String topic, final int count) throws Exception {
        TestUtils.waitForCondition(() -> {
            final List<TopicPartitionInfo> partitions = describe(admin, topic).partitions();
            return partitions.size() == count && partitions.stream().noneMatch(TopicPartitionInfo::isDraining) &&
                partitions.stream().allMatch(partition -> partition.leader() != null);
        }, WAIT_MS, () -> "Expected " + count + " active partitions in " + topic + " but found " + describeQuietly(admin, topic));
    }

    static String describeQuietly(final Admin admin, final String topic) {
        try {
            return describe(admin, topic).partitions().stream()
                .map(partition -> partition.partition() + ":" + partition.drainState())
                .collect(Collectors.joining(", ", "[", "]"));
        } catch (final Exception e) {
            return "no description: " + e;
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Committed offsets of an application
    // ---------------------------------------------------------------------------------------------------------

    /**
     * The offsets that the application has committed, by partition, under either rebalance protocol.
     */
    static Map<TopicPartition, Long> committedOffsets(final Admin admin, final String applicationId, final String groupProtocol)
        throws Exception {
        final Map<TopicPartition, Long> offsets = new TreeMap<>((a, b) -> a.toString().compareTo(b.toString()));
        if (STREAMS.equals(groupProtocol)) {
            admin.listStreamsGroupOffsets(Map.of(applicationId, new ListStreamsGroupOffsetsSpec()))
                .partitionsToOffsetAndMetadata(applicationId).get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .forEach((partition, offset) -> {
                    if (offset != null) {
                        offsets.put(partition, offset.offset());
                    }
                });
        } else {
            admin.listConsumerGroupOffsets(applicationId).partitionsToOffsetAndMetadata()
                .get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .forEach((partition, offset) -> {
                    if (offset != null) {
                        offsets.put(partition, offset.offset());
                    }
                });
        }
        return offsets;
    }

    static String committedOffsetsQuietly(final Admin admin, final String applicationId, final String groupProtocol) {
        try {
            return committedOffsets(admin, applicationId, groupProtocol).toString();
        } catch (final Exception e) {
            return "no committed offsets: " + e;
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Applications
    // ---------------------------------------------------------------------------------------------------------

    /**
     * The configuration of an application that commits often and refreshes its metadata every second, so that it
     * follows a change of its topics quickly. Each call uses a new, empty state directory.
     */
    static Properties streamsConfig(final EmbeddedKafkaCluster cluster, final String applicationId, final String groupProtocol,
                                    final String guarantee) {
        final Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.bootstrapServers());
        config.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        config.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        config.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 2);
        config.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100);
        config.put(StreamsConfig.METADATA_MAX_AGE_CONFIG, 1000);
        config.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        config.put(StreamsConfig.GROUP_PROTOCOL_CONFIG, groupProtocol);
        config.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, guarantee);
        config.put(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath());
        config.put(StreamsConfig.consumerPrefix(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG), "earliest");
        if (CLASSIC.equals(groupProtocol)) {
            // A stream thread that dies does not leave its group, and the group waits for its session to time
            // out before the next rebalance completes.
            config.put(StreamsConfig.consumerPrefix(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG), 10000);
        }
        return config;
    }

    /**
     * The directory in which the application of the given configuration keeps the state of its tasks.
     */
    static File stateDirectory(final Properties streamsConfig) {
        return new File(streamsConfig.getProperty(StreamsConfig.STATE_DIR_CONFIG), streamsConfig.getProperty(StreamsConfig.APPLICATION_ID_CONFIG));
    }

    /**
     * The task directories that exist in the state directory of the application.
     */
    static Set<String> taskDirectories(final Properties streamsConfig) {
        final File[] directories = stateDirectory(streamsConfig).listFiles(file -> file.isDirectory() && file.getName().matches("\\d+_\\d+"));
        final Set<String> names = new TreeSet<>();
        if (directories != null) {
            for (final File directory : directories) {
                names.add(directory.getName());
            }
        }
        return names;
    }

    /**
     * A running application, with every exception that reached its uncaught exception handler and every state it
     * has been in.
     */
    static final class Application implements AutoCloseable {
        final KafkaStreams streams;
        final List<Throwable> errors = new CopyOnWriteArrayList<>();
        final List<KafkaStreams.State> states = new CopyOnWriteArrayList<>();

        Application(final StreamsBuilder builder, final Properties config) throws Exception {
            this(builder.build(), config, true);
        }

        Application(final Topology topology, final Properties config) throws Exception {
            this(topology, config, true);
        }

        /**
         * @param mustStart whether the application is expected to reach RUNNING; a test that is finding out
         *                  whether it can start passes false.
         */
        Application(final Topology topology, final Properties config, final boolean mustStart) throws Exception {
            streams = new KafkaStreams(topology, config);
            streams.setStateListener((newState, oldState) -> states.add(newState));
            streams.setUncaughtExceptionHandler(exception -> {
                errors.add(exception);
                // A thread that keeps failing would be replaced forever: after a few failures, give up loudly.
                return errors.size() < 3 ?
                    StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD :
                    StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
            });
            streams.start();
            if (mustStart) {
                waitForRunning("starting");
            }
        }

        void waitForRunning(final String phase) throws Exception {
            TestUtils.waitForCondition(() -> streams.state() == KafkaStreams.State.RUNNING, WAIT_MS,
                () -> "The application is " + streams.state() + " while " + phase + ", after " + describeErrors());
        }

        Set<String> activeTasks() {
            return tasks(thread -> thread.activeTasks().stream().map(task -> task.taskId().toString()).collect(Collectors.toSet()));
        }

        Set<String> standbyTasks() {
            return tasks(thread -> thread.standbyTasks().stream().map(task -> task.taskId().toString()).collect(Collectors.toSet()));
        }

        private Set<String> tasks(final Function<ThreadMetadata, Set<String>> tasksOfThread) {
            final Set<String> tasks = new TreeSet<>();
            for (final ThreadMetadata thread : streams.metadataForLocalThreads()) {
                tasks.addAll(tasksOfThread.apply(thread));
            }
            return tasks;
        }

        /**
         * The partitions that the active tasks of the application read.
         */
        Set<TopicPartition> activePartitions() {
            final Set<TopicPartition> partitions = new HashSet<>();
            for (final ThreadMetadata thread : streams.metadataForLocalThreads()) {
                thread.activeTasks().forEach(task -> partitions.addAll(task.topicPartitions()));
            }
            return partitions;
        }

        /**
         * Wait until the application is RUNNING with exactly the given active tasks.
         */
        void waitForTasks(final Set<String> expected, final String phase) throws Exception {
            TestUtils.waitForCondition(() -> streams.state() == KafkaStreams.State.RUNNING && activeTasks().equals(expected),
                WAIT_MS, () -> "The application is " + streams.state() + " with tasks " + activeTasks() + " while " + phase +
                    ", expected " + expected + ", after " + describeErrors());
        }

        String describeErrors() {
            return errors.stream()
                .map(error -> error + (error.getCause() == null ? "" : " caused by " + error.getCause()))
                .collect(Collectors.joining("; ", "[", "]"));
        }

        /**
         * Nothing reached the uncaught exception handler, and the application never left the states in which it
         * processes or rebalances.
         */
        void assertUndisturbed(final String phase) {
            assertEquals(List.of(), errors, "Exceptions reached the uncaught exception handler while " + phase + ": " + describeErrors());
            final Set<KafkaStreams.State> unexpected = new HashSet<>(states);
            unexpected.removeAll(Set.of(KafkaStreams.State.REBALANCING, KafkaStreams.State.RUNNING));
            assertEquals(Set.of(), unexpected, "The application left RUNNING and REBALANCING while " + phase + ": " + states);
        }

        /**
         * Stop the application and take its members out of the group. A member that stays in the group until its
         * session times out, which is what an application does by default, holds up the next rebalance of the
         * group, such as the one of the application that a test starts next.
         */
        @Override
        public void close() {
            streams.close(CloseOptions.timeout(Duration.ofSeconds(60))
                .withGroupMembershipOperation(CloseOptions.GroupMembershipOperation.LEAVE_GROUP));
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Reading and writing
    // ---------------------------------------------------------------------------------------------------------

    /**
     * Reads every partition of a topic from its beginning and remembers each record once, by partition and offset.
     * Draining partitions are read like any other, and a partition that is created again is read from its start.
     */
    static final class Output<V> implements AutoCloseable {
        final KafkaConsumer<String, V> consumer;
        final String topic;
        /**
         * The latest value of each key, in the order in which the records were read.
         */
        final Map<String, V> latest = new HashMap<>();
        /**
         * Every record that was read, in the order in which it was read.
         */
        final List<ConsumerRecord<String, V>> records = new ArrayList<>();
        final Map<String, Set<Integer>> partitionsByValue = new HashMap<>();
        final Map<String, Integer> countByValue = new HashMap<>();
        private final Map<Integer, Long> nextOffsets = new HashMap<>();

        Output(final EmbeddedKafkaCluster cluster, final String topic, final Class<?> valueDeserializer, final boolean committedOnly) {
            this.topic = topic;
            final Properties config = new Properties();
            config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.bootstrapServers());
            config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, valueDeserializer);
            config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, committedOnly ? "read_committed" : "read_uncommitted");
            config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            config.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, 500);
            consumer = new KafkaConsumer<>(config);
        }

        /**
         * Poll every partition that the topic currently has, including draining ones.
         */
        void poll() {
            final Set<TopicPartition> partitions = consumer.partitionsFor(topic).stream()
                .map(partition -> new TopicPartition(topic, partition.partition())).collect(Collectors.toSet());
            if (!partitions.equals(consumer.assignment())) {
                final Set<TopicPartition> added = new HashSet<>(partitions);
                added.removeAll(consumer.assignment());
                consumer.assign(partitions);
                consumer.seekToBeginning(added);
            }
            for (final ConsumerRecord<String, V> record : consumer.poll(Duration.ofMillis(200))) {
                // A partition that left the assignment and came back is read from its beginning again.
                if (record.offset() < nextOffsets.getOrDefault(record.partition(), 0L)) {
                    continue;
                }
                nextOffsets.put(record.partition(), record.offset() + 1);
                records.add(record);
                latest.put(record.key(), record.value());
                final String value = String.valueOf(record.value());
                partitionsByValue.computeIfAbsent(value, v -> new TreeSet<>()).add(record.partition());
                countByValue.merge(value, 1, Integer::sum);
            }
        }

        void waitForValues(final Collection<String> expected, final Application application, final String phase) throws Exception {
            TestUtils.waitForCondition(() -> {
                poll();
                return partitionsByValue.keySet().containsAll(expected);
            }, WAIT_MS, () -> {
                final Set<String> missing = new TreeSet<>(expected);
                missing.removeAll(partitionsByValue.keySet());
                return topic + " is missing " + missing + " while " + phase + "; the application is " +
                    application.streams.state() + " with tasks " + application.activeTasks() + " after " + application.describeErrors();
            });
        }

        /**
         * Each of the values was written to the topic exactly once: none was lost and none was processed twice.
         * Polls once more first, so that a second copy that follows the first one is seen.
         */
        void assertExactlyOnce(final Collection<String> values, final String phase) {
            for (int i = 0; i < 3; i++) {
                poll();
            }
            final Map<String, Integer> unexpected = new TreeMap<>();
            for (final String value : values) {
                final int count = countByValue.getOrDefault(value, 0);
                if (count != 1) {
                    unexpected.put(value, count);
                }
            }
            assertEquals(Map.of(), unexpected, "Values of " + topic + " that were not written exactly once while " + phase);
        }

        /**
         * The offsets at which the given value was read, by partition.
         */
        Map<Integer, Long> offsetsOf(final String value) {
            final Map<Integer, Long> offsets = new TreeMap<>();
            for (final ConsumerRecord<String, V> record : records) {
                if (value.equals(String.valueOf(record.value()))) {
                    offsets.put(record.partition(), record.offset());
                }
            }
            return offsets;
        }

        @Override
        public void close() {
            consumer.close();
        }
    }

    /**
     * A producer for the input of an application. It keeps its metadata for as long as its sends succeed, so that
     * it can write to a partition that started draining after it first wrote to the topic, as a producer that has
     * not refreshed its metadata does during the write grace period.
     */
    static KafkaProducer<String, String> producer(final EmbeddedKafkaCluster cluster) {
        final Properties config = new Properties();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.bootstrapServers());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.METADATA_MAX_AGE_CONFIG, (int) NEVER_MS);
        config.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        return new KafkaProducer<>(config);
    }

    /**
     * Write {@code perPartition} records with the key {@code key-partition} and the values
     * {@code phase-partition-i} to each of the partitions and return the values.
     */
    static List<String> produce(final KafkaProducer<String, String> producer, final String topic, final String phase,
                                final Collection<Integer> partitions, final int perPartition) throws Exception {
        final List<String> values = new ArrayList<>();
        for (final int partition : partitions) {
            for (int i = 0; i < perPartition; i++) {
                final String value = phase + "-" + partition + "-" + i;
                producer.send(new ProducerRecord<>(topic, partition, "key-" + partition, value)).get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                values.add(value);
            }
        }
        return values;
    }

    /**
     * Write one record to the partition and return its offset.
     */
    static long produceOne(final KafkaProducer<String, String> producer, final String topic, final int partition,
                           final String key, final String value) throws Exception {
        return producer.send(new ProducerRecord<>(topic, partition, key, value)).get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS).offset();
    }

    /**
     * Write {@code count} records whose value doubles as their key, so that the partition that the default
     * partitioner chooses can be derived from the value, and return the values.
     */
    static List<String> produceKeyed(final KafkaProducer<String, String> producer, final String topic, final String phase,
                                     final int count) throws Exception {
        final List<String> values = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            final String value = phase + "-" + i;
            producer.send(new ProducerRecord<>(topic, value, value)).get(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            values.add(value);
        }
        return values;
    }

    /**
     * Wait until the latest value that the topic holds for each of the keys is the expected one.
     */
    static void waitForCounts(final Output<Long> counts, final Map<String, Long> expected, final Application application)
        throws Exception {
        TestUtils.waitForCondition(() -> {
            counts.poll();
            return expected.entrySet().stream().allMatch(entry -> entry.getValue().equals(counts.latest.get(entry.getKey())));
        }, WAIT_MS, () -> "Expected counts " + expected + " but the latest are " + counts.latest + "; the application is " +
            application.streams.state() + " with tasks " + application.activeTasks() + " after " + application.describeErrors());
    }

    /**
     * Wait until an exception whose message, or whose cause's message, contains the given text has reached the
     * uncaught exception handler of the application, and return it.
     */
    static Throwable waitForError(final Application application, final String text, final String phase) throws Exception {
        final Throwable[] found = new Throwable[1];
        TestUtils.waitForCondition(() -> {
            for (final Throwable error : application.errors) {
                for (Throwable cause = error; cause != null; cause = cause.getCause()) {
                    if (String.valueOf(cause.getMessage()).contains(text)) {
                        found[0] = error;
                        return true;
                    }
                }
            }
            return false;
        }, WAIT_MS, () -> "No exception that mentions " + text + " reached the uncaught exception handler while " + phase +
            "; the application is " + application.streams.state() + " with tasks " + application.activeTasks() +
            " after " + application.describeErrors());
        return found[0];
    }

    /**
     * A partitioner that an application supplies itself: it sends every record to the highest partition that
     * it is told about, which is the first one to be deleted.
     */
    static final class HighestPartitioner implements StreamPartitioner<String, String> {
        @Override
        public Optional<Set<Integer>> partitions(final String topic, final String key, final String value, final int numPartitions) {
            return Optional.of(Set.of(numPartitions - 1));
        }
    }

    static List<String> prefixed(final String prefix, final Collection<String> values) {
        return values.stream().map(value -> prefix + value).toList();
    }

    /**
     * Whether the condition holds on every one of a number of checks that are spread over the given time. This is
     * for what must not happen while something else blocks it: a slow machine cannot make it fail.
     */
    static void assertHolds(final long durationMs, final TestCondition condition, final String message) throws Exception {
        final long deadline = System.currentTimeMillis() + durationMs;
        do {
            assertTrue(condition.holds(), message);
            Thread.sleep(200);
        } while (System.currentTimeMillis() < deadline);
    }

    @FunctionalInterface
    interface TestCondition {
        boolean holds() throws Exception;
    }
}
