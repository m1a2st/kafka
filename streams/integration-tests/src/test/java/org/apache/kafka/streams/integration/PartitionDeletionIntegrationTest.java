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
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.internals.BuiltInPartitioner;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.integration.utils.EmbeddedKafkaCluster;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.StreamPartitioner;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.kafka.streams.utils.TestUtils.safeUniqueTestName;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Kafka Streams applications that are running when partitions of their source or sink topics are deleted, under
 * both rebalance protocols.
 */
@Tag("integration")
@Timeout(600)
public class PartitionDeletionIntegrationTest {
    private static final EmbeddedKafkaCluster CLUSTER = new EmbeddedKafkaCluster(1, brokerConfig());

    private static Properties brokerConfig() {
        final Properties config = new Properties();
        config.put("partition.drain.confirmation.interval.ms", "200");
        return config;
    }

    /**
     * A partitioner that an application supplies itself: it sends every record to the highest partition that
     * it is told about, which is the first one to be deleted.
     */
    public static class HighestPartitioner implements StreamPartitioner<String, String> {
        @Override
        public Optional<Set<Integer>> partitions(final String topic, final String key, final String value, final int numPartitions) {
            return Optional.of(Set.of(numPartitions - 1));
        }
    }

    @BeforeAll
    public static void startCluster() {
        CLUSTER.start();
    }

    @AfterAll
    public static void closeCluster() {
        CLUSTER.stop();
    }

    private static Properties streamsConfig(final String applicationId, final String groupProtocol, final String guarantee) {
        final Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, CLUSTER.bootstrapServers());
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
        // A record that was routed to a partition just before it started draining fails quickly and is retried.
        config.put(StreamsConfig.producerPrefix(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG), 6000);
        config.put(StreamsConfig.producerPrefix(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG), 3000);
        return config;
    }

    /**
     * A running application, with every exception that reached its uncaught exception handler.
     */
    private static final class Application implements AutoCloseable {
        final KafkaStreams streams;
        final List<Throwable> errors = new CopyOnWriteArrayList<>();

        Application(final StreamsBuilder builder, final Properties config) throws Exception {
            this(builder, config, true);
        }

        /**
         * @param mustStart whether the application is expected to reach RUNNING; a test that is finding out
         *                  whether it can start passes false.
         */
        Application(final StreamsBuilder builder, final Properties config, final boolean mustStart) throws Exception {
            streams = new KafkaStreams(builder.build(), config);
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
            TestUtils.waitForCondition(() -> streams.state() == KafkaStreams.State.RUNNING, 90000,
                () -> "The application is " + streams.state() + " while " + phase + ", after " + errors);
        }

        Set<String> activeTasks() {
            return streams.metadataForLocalThreads().stream()
                .flatMap(thread -> thread.activeTasks().stream())
                .map(task -> task.taskId().toString())
                .collect(Collectors.toCollection(TreeSet::new));
        }

        void waitForTasks(final Set<String> expected, final String phase) throws Exception {
            TestUtils.waitForCondition(() -> streams.state() == KafkaStreams.State.RUNNING && activeTasks().equals(expected),
                90000, () -> "The application is " + streams.state() + " with tasks " + activeTasks() + " while " + phase +
                    ", expected " + expected + ", after " + errors);
        }

        @Override
        public void close() {
            streams.close(Duration.ofSeconds(30));
        }
    }

    /**
     * Reads a topic from its beginning and remembers which partition each value arrived on.
     */
    private static final class Output<V> implements AutoCloseable {
        final KafkaConsumer<String, V> consumer;
        final String topic;
        final Map<String, V> latest = new HashMap<>();
        final Map<String, Set<Integer>> partitionsByValue = new HashMap<>();

        Output(final String topic, final Class<?> valueDeserializer, final boolean committedOnly) {
            this.topic = topic;
            final Properties config = new Properties();
            config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, CLUSTER.bootstrapServers());
            config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, valueDeserializer);
            config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, committedOnly ? "read_committed" : "read_uncommitted");
            config.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, 1000);
            consumer = new KafkaConsumer<>(config);
        }

        /**
         * Poll every partition that the topic currently has, including draining ones, from the beginning.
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
            consumer.poll(Duration.ofMillis(200)).forEach(record -> {
                latest.put(record.key(), record.value());
                partitionsByValue.computeIfAbsent(String.valueOf(record.value()), value -> new HashSet<>()).add(record.partition());
            });
        }

        void waitForValues(final Collection<String> expected, final Application application, final String phase) throws Exception {
            TestUtils.waitForCondition(() -> {
                poll();
                return partitionsByValue.keySet().containsAll(expected);
            }, 120000, () -> {
                final Set<String> missing = new TreeSet<>(expected);
                missing.removeAll(partitionsByValue.keySet());
                return topic + " is missing " + missing + " while " + phase + "; the application is " +
                    application.streams.state() + " with tasks " + application.activeTasks() + " after " + application.errors;
            });
        }

        @Override
        public void close() {
            consumer.close();
        }
    }

    private static KafkaProducer<String, String> producer() {
        final Properties config = new Properties();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, CLUSTER.bootstrapServers());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return new KafkaProducer<>(config);
    }

    private static List<String> produce(final KafkaProducer<String, String> producer, final String topic, final String phase,
                                        final Collection<Integer> partitions, final int perPartition) throws Exception {
        final List<String> values = new ArrayList<>();
        for (final int partition : partitions) {
            for (int i = 0; i < perPartition; i++) {
                final String value = phase + "-" + partition + "-" + i;
                producer.send(new ProducerRecord<>(topic, partition, "key-" + partition, value)).get(20, TimeUnit.SECONDS);
                values.add(value);
            }
        }
        return values;
    }

    private static void createTopic(final String topic, final int partitions, final long drainTimeoutMs) {
        CLUSTER.createTopic(topic, partitions, 1, Map.of(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, Long.toString(drainTimeoutMs)));
    }

    private static TopicDescription describe(final Admin admin, final String topic) throws Exception {
        return admin.describeTopics(List.of(topic)).allTopicNames().get(20, TimeUnit.SECONDS).get(topic);
    }

    private static void waitForCount(final Admin admin, final String topic, final int expected) throws Exception {
        TestUtils.waitForCondition(() -> describe(admin, topic).partitions().size() == expected,
            90000, "Expected " + expected + " physical partitions in " + topic);
    }

    private static void waitForDraining(final Admin admin, final String topic, final int partition) throws Exception {
        TestUtils.waitForCondition(() -> {
            final TopicDescription description = describe(admin, topic);
            return description.partitions().size() > partition && description.partitions().get(partition).isDraining();
        }, 30000, "Expected draining partition " + topic + "-" + partition);
    }

    @ParameterizedTest
    @CsvSource({"classic,at_least_once", "classic,exactly_once_v2", "streams,at_least_once", "streams,exactly_once_v2"})
    public void statelessApplicationFollowsSourceRemovalAndRecreation(final String groupProtocol, final String guarantee,
                                                                      final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        createTopic(input, 3, 0);
        createTopic(output, 1, 600000);
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream(input, Consumed.with(Serdes.String(), Serdes.String()))
            .mapValues(value -> "processed-" + value)
            .to(output, Produced.with(Serdes.String(), Serdes.String()));

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer();
             final Output<String> results = new Output<>(output, StringDeserializer.class, guarantee.equals(StreamsConfig.EXACTLY_ONCE_V2));
             final Application application = new Application(builder, streamsConfig("app-" + name, groupProtocol, guarantee))) {
            application.waitForTasks(Set.of("0_0", "0_1", "0_2"), "active");
            results.waitForValues(processed(produce(producer, input, "active", List.of(0, 1, 2), 3)), application, "active");

            // The tail is deleted and removed while the application runs.
            admin.deletePartitions(Map.of(input, 2)).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, input, 2);
            application.waitForTasks(Set.of("0_0", "0_1"), "removed");
            results.waitForValues(processed(produce(producer, input, "removed", List.of(0, 1), 3)), application, "removed");

            // The removed ID comes back with more records than the application had read from the old partition.
            admin.createPartitions(Map.of(input, NewPartitions.increaseTo(3))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, input, 3);
            results.waitForValues(processed(produce(producer, input, "recreated", List.of(2), 6)), application, "recreated");
            application.waitForTasks(Set.of("0_0", "0_1", "0_2"), "recreated");
            assertEquals(List.of(), application.errors, "The application must follow the source topic without failing");
        }
    }

    private static List<String> processed(final List<String> values) {
        return values.stream().map(value -> "processed-" + value).toList();
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void statefulApplicationKeepsItsStateAcrossSourceRemovalAndRestart(final String groupProtocol, final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        final String changelog = applicationId + "-counts-changelog";
        createTopic(input, 3, 0);
        createTopic(output, 1, 600000);
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream(input, Consumed.with(Serdes.String(), Serdes.String()))
            .groupByKey()
            .count(Materialized.as("counts"))
            .toStream()
            .to(output, Produced.with(Serdes.String(), Serdes.Long()));

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer();
             final Output<Long> counts = new Output<>(output, LongDeserializer.class, false)) {
            try (final Application application = new Application(builder, streamsConfig(applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
                produce(producer, input, "active", List.of(0, 1, 2), 2);
                waitForCounts(counts, Map.of("key-0", 2L, "key-1", 2L, "key-2", 2L), application);
                assertEquals(3, describe(admin, changelog).partitions().size());

                admin.deletePartitions(Map.of(input, 2)).all().get(20, TimeUnit.SECONDS);
                waitForCount(admin, input, 2);
                application.waitForTasks(Set.of("0_0", "0_1"), "removed");
                produce(producer, input, "removed", List.of(0, 1), 1);
                waitForCounts(counts, Map.of("key-0", 3L, "key-1", 3L), application);
                assertEquals(List.of(), application.errors, "The application must follow the source topic without failing");
            }
            // The changelog keeps the partition of the task that no longer exists.
            assertEquals(3, describe(admin, changelog).partitions().size());

            // A restart with an empty state directory validates the internal topics and restores from the changelog.
            try (final Application restarted = new Application(builder, streamsConfig(applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
                restarted.waitForTasks(Set.of("0_0", "0_1"), "restarted");
                produce(producer, input, "restarted", List.of(0, 1), 1);
                waitForCounts(counts, Map.of("key-0", 4L, "key-1", 4L), restarted);
                assertEquals(List.of(), restarted.errors, "The application must restart with a surplus changelog partition");
            }
        }
    }

    private static void waitForCounts(final Output<Long> counts, final Map<String, Long> expected, final Application application)
        throws Exception {
        TestUtils.waitForCondition(() -> {
            counts.poll();
            return expected.entrySet().stream().allMatch(entry -> entry.getValue().equals(counts.latest.get(entry.getKey())));
        }, 120000, () -> "Expected counts " + expected + " but the latest are " + counts.latest + "; the application is " +
            application.streams.state() + " with tasks " + application.activeTasks() + " after " + application.errors);
    }

    @ParameterizedTest
    @CsvSource({"classic,at_least_once", "classic,exactly_once_v2", "streams,at_least_once", "streams,exactly_once_v2"})
    public void sinkPartitionersFollowDrainAndReopening(final String groupProtocol, final String guarantee, final TestInfo testInfo)
        throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String byKey = "by-key-" + name;
        final String byCustom = "by-custom-" + name;
        createTopic(input, 1, 600000);
        createTopic(byKey, 4, 600000);
        createTopic(byCustom, 4, 600000);
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> stream = builder.stream(input, Consumed.with(Serdes.String(), Serdes.String()));
        stream.to(byKey, Produced.with(Serdes.String(), Serdes.String()));
        stream.to(byCustom, Produced.with(Serdes.String(), Serdes.String()).withStreamPartitioner(new HighestPartitioner()));
        final boolean committedOnly = guarantee.equals(StreamsConfig.EXACTLY_ONCE_V2);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer();
             final Output<String> keyed = new Output<>(byKey, StringDeserializer.class, committedOnly);
             final Output<String> custom = new Output<>(byCustom, StringDeserializer.class, committedOnly);
             final Application application = new Application(builder, streamsConfig("app-" + name, groupProtocol, guarantee))) {
            final List<String> active = produceKeyed(producer, input, "active", 32);
            keyed.waitForValues(active, application, "active");
            custom.waitForValues(active, application, "active");
            verifySinkRouting(keyed, custom, active, 4);

            // Both sink topics lose their upper half. The application is not restarted and is not told.
            admin.deletePartitions(Map.of(byKey, 2, byCustom, 2)).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, byKey, 3);
            waitForDraining(admin, byCustom, 3);
            final List<String> draining = produceKeyed(producer, input, "draining", 32);
            keyed.waitForValues(draining, application, "draining");
            custom.waitForValues(draining, application, "draining");
            verifySinkRouting(keyed, custom, draining, 2);

            // The drains are cancelled and the partitioners are shown all four partitions again.
            admin.createPartitions(Map.of(byKey, NewPartitions.increaseTo(4), byCustom, NewPartitions.increaseTo(4)))
                .all().get(20, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> {
                final List<String> probe = produceKeyed(producer, input, "probe-" + System.nanoTime(), 1);
                custom.waitForValues(probe, application, "reopened");
                return custom.partitionsByValue.get(probe.get(0)).contains(3);
            }, 60000, "The custom partitioner was never shown the reopened partitions");
            final List<String> reopened = produceKeyed(producer, input, "reopened", 32);
            keyed.waitForValues(reopened, application, "reopened");
            custom.waitForValues(reopened, application, "reopened");
            verifySinkRouting(keyed, custom, reopened, 4);
            application.waitForRunning("reopened");
        }
    }

    /**
     * What happened to an application, for a test whose purpose is to establish that.
     */
    private static String outcome(final String step, final Application application, final boolean processed) {
        final String outcome = "OUTCOME " + step + ": state=" + application.streams.state() + " processed=" + processed +
            " tasks=" + application.activeTasks() + " errors=" + application.errors.stream()
                .map(error -> error + (error.getCause() == null ? "" : " caused by " + error.getCause())).toList();
        System.out.println(outcome);
        return outcome;
    }

    private static boolean countReaches(final Output<Long> counts, final String key, final long expected, final long timeoutMs) {
        final long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            counts.poll();
            if (Long.valueOf(expected).equals(counts.latest.get(key))) {
                return true;
            }
        }
        return false;
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void repartitioningApplicationAfterSourceRemoval(final String groupProtocol, final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        createTopic(input, 3, 0);
        createTopic(output, 1, 600000);
        // Grouping by a new key sends the records through a repartition topic, which the application created
        // with as many partitions as its source had at the time.
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream(input, Consumed.with(Serdes.String(), Serdes.String()))
            .selectKey((key, value) -> value.substring(0, 1))
            .groupByKey()
            .count(Materialized.as("by-letter"))
            .toStream()
            .to(output, Produced.with(Serdes.String(), Serdes.Long()));

        final List<String> outcomes = new ArrayList<>();
        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer();
             final Output<Long> counts = new Output<>(output, LongDeserializer.class, false)) {
            try (final Application application = new Application(builder, streamsConfig(applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
                for (final int partition : List.of(0, 1, 2)) {
                    producer.send(new ProducerRecord<>(input, partition, "key", "a-" + partition)).get(20, TimeUnit.SECONDS);
                }
                assertTrue(countReaches(counts, "a", 3L, 60000), "The application must count the records before the removal");
                assertEquals(3, describe(admin, applicationId + "-by-letter-repartition").partitions().size());

                admin.deletePartitions(Map.of(input, 2)).all().get(20, TimeUnit.SECONDS);
                waitForCount(admin, input, 2);
                producer.send(new ProducerRecord<>(input, 0, "key", "a-after-removal")).get(20, TimeUnit.SECONDS);
                outcomes.add(outcome("running after the removal", application, countReaches(counts, "a", 4L, 60000)));

                // The removal makes the group rebalance. Wait for the task of the removed partition to go, or
                // for the application to fail, and see whether it still processes records afterwards.
                final long deadline = System.currentTimeMillis() + 90000;
                while (System.currentTimeMillis() < deadline && application.errors.isEmpty() && application.activeTasks().contains("0_2")) {
                    Thread.sleep(200);
                }
                producer.send(new ProducerRecord<>(input, 1, "key", "a-after-rebalance")).get(20, TimeUnit.SECONDS);
                outcomes.add(outcome("running after the rebalance", application, countReaches(counts, "a", 5L, 60000)));
                // Repartition topics must keep the partition count of their source, so this is where shrinking
                // the source of such an application without resetting it ends: the rebalance reports the mismatch.
                assertTrue(application.errors.stream().anyMatch(error -> String.valueOf(error.getMessage()).contains("-by-letter-repartition")),
                    "The rebalance after the removal must report the mismatched repartition topic: " + outcomes);
            }
            try (final Application restarted = new Application(builder, streamsConfig(applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE), false)) {
                producer.send(new ProducerRecord<>(input, 1, "key", "a-after-restart")).get(20, TimeUnit.SECONDS);
                final long expected = counts.latest.get("a") + 1;
                outcomes.add(outcome("restarted after the removal", restarted, countReaches(counts, "a", expected, 60000)));
                // The repartition topic no longer matches the source. The application refuses to start, and
                // says which topic is wrong, rather than process with partitions that do not line up.
                assertTrue(restarted.errors.stream().anyMatch(error -> String.valueOf(error.getMessage()).contains("-by-letter-repartition")),
                    "A restart with a mismatched repartition topic must name the topic: " + outcomes);
            }
        }
        // Either the application carries on, or it says why it cannot. It must not stop quietly.
        for (final String outcome : outcomes) {
            assertTrue(outcome.contains("processed=true") || !outcome.contains("errors=[]") || outcome.contains("state=ERROR"),
                "The application stopped processing without reporting anything: " + outcomes);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void globalTableApplicationAfterItsTopicShrinksAndGrowsBack(final String groupProtocol, final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String global = "global-" + name;
        final String input = "input-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        createTopic(global, 3, 0);
        createTopic(input, 1, 600000);
        createTopic(output, 1, 600000);
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream(input, Consumed.with(Serdes.String(), Serdes.String()))
            .join(builder.globalTable(global, Consumed.with(Serdes.String(), Serdes.String()), Materialized.as("global-store")),
                (key, value) -> key, (value, tableValue) -> value + "+" + tableValue)
            .to(output, Produced.with(Serdes.String(), Serdes.String()));

        final List<String> outcomes = new ArrayList<>();
        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer();
             final Output<String> results = new Output<>(output, StringDeserializer.class, false)) {
            producer.send(new ProducerRecord<>(global, 0, "g0", "zero")).get(20, TimeUnit.SECONDS);
            producer.send(new ProducerRecord<>(global, 1, "g1", "one")).get(20, TimeUnit.SECONDS);
            producer.send(new ProducerRecord<>(global, 2, "g2", "two")).get(20, TimeUnit.SECONDS);
            try (final Application application = new Application(builder, streamsConfig(applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
                producer.send(new ProducerRecord<>(input, "g0", "in-1")).get(20, TimeUnit.SECONDS);
                producer.send(new ProducerRecord<>(input, "g2", "in-2")).get(20, TimeUnit.SECONDS);
                results.waitForValues(List.of("in-1+zero", "in-2+two"), application, "active");

                // The global topic loses its tail. The table keeps following the partitions that are left.
                admin.deletePartitions(Map.of(global, 2)).all().get(20, TimeUnit.SECONDS);
                waitForCount(admin, global, 2);
                producer.send(new ProducerRecord<>(global, 0, "g0", "zero-updated")).get(20, TimeUnit.SECONDS);
                TestUtils.waitForCondition(() -> {
                    producer.send(new ProducerRecord<>(input, "g0", "in-3")).get(20, TimeUnit.SECONDS);
                    results.poll();
                    return results.partitionsByValue.containsKey("in-3+zero-updated");
                }, 60000, () -> "The global table stopped following its retained partitions: " + outcome("removed", application, false));
                producer.send(new ProducerRecord<>(input, "g1", "in-4")).get(20, TimeUnit.SECONDS);
                results.waitForValues(List.of("in-4+one"), application, "removed");
                assertEquals(List.of(), application.errors, "The application must survive the shrinking of its global topic");
                application.waitForRunning("removed");

                // The removed ID comes back with a new value for the key that used to live there.
                admin.createPartitions(Map.of(global, NewPartitions.increaseTo(3))).all().get(20, TimeUnit.SECONDS);
                waitForCount(admin, global, 3);
                producer.send(new ProducerRecord<>(global, 2, "g2", "two-recreated")).get(20, TimeUnit.SECONDS);
                producer.send(new ProducerRecord<>(global, 2, "g2", "two-recreated-again")).get(20, TimeUnit.SECONDS);
                boolean followed = false;
                final long deadline = System.currentTimeMillis() + 45000;
                while (!followed && System.currentTimeMillis() < deadline && application.errors.isEmpty()) {
                    producer.send(new ProducerRecord<>(input, "g2", "in-5")).get(20, TimeUnit.SECONDS);
                    results.poll();
                    followed = results.partitionsByValue.containsKey("in-5+two-recreated-again");
                }
                outcomes.add(outcome("running after the recreation", application, followed));
            }
            // A restart with an empty state directory rebuilds the table from the topic as it is now.
            try (final Application restarted = new Application(builder, streamsConfig(applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
                producer.send(new ProducerRecord<>(input, "g2", "in-6")).get(20, TimeUnit.SECONDS);
                producer.send(new ProducerRecord<>(input, "g0", "in-7")).get(20, TimeUnit.SECONDS);
                results.waitForValues(List.of("in-6+two-recreated-again", "in-7+zero-updated"), restarted, "restarted");
                assertEquals(List.of(), restarted.errors);
            }
        }
        // While it runs, the application either picks up the recreated partition or says why it cannot.
        assertTrue(outcomes.get(0).contains("processed=true") || !outcomes.get(0).contains("errors=[]"),
            "The global table ignored the recreated partition without reporting anything: " + outcomes);
    }

    private static List<String> produceKeyed(final KafkaProducer<String, String> producer, final String topic, final String phase,
                                             final int count) throws Exception {
        final List<String> values = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            final String value = phase + "-" + i;
            // The value doubles as the key, so that the expected partition can be derived from it.
            producer.send(new ProducerRecord<>(topic, value, value)).get(20, TimeUnit.SECONDS);
            values.add(value);
        }
        return values;
    }

    /**
     * Every record went where its partitioner would send it given the number of partitions that producers may
     * write to. A record that was first routed with an outdated count fails and is processed again, so the
     * expected partition is always among the ones a value arrived on, and nothing arrives on a draining partition.
     */
    private static void verifySinkRouting(final Output<String> keyed, final Output<String> custom, final List<String> values,
                                          final int activeCount) {
        for (final String value : values) {
            final int byKey = BuiltInPartitioner.partitionForKey(value.getBytes(StandardCharsets.UTF_8), activeCount);
            assertEquals(Set.of(byKey), keyed.partitionsByValue.get(value), "Partition of " + value + " by key with " + activeCount);
            assertEquals(Set.of(activeCount - 1), custom.partitionsByValue.get(value),
                "Partition of " + value + " by the custom partitioner with " + activeCount);
            assertTrue(keyed.partitionsByValue.get(value).stream().allMatch(partition -> partition < activeCount));
        }
    }
}
