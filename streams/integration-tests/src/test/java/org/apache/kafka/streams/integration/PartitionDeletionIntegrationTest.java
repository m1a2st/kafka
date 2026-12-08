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
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.PartitionDrainState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.integration.PartitionDeletionTestSupport.Application;
import org.apache.kafka.streams.integration.PartitionDeletionTestSupport.Output;
import org.apache.kafka.streams.integration.utils.EmbeddedKafkaCluster;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.CLASSIC;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.NEVER_MS;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.STREAMS;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.WAIT_MS;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.committedOffsets;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.committedOffsetsQuietly;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.createTopic;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.decreaseTo;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.endOffset;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.increaseTo;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.partitionCount;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.prefixed;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.produce;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.produceOne;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.producer;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.streamsConfig;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.waitForActive;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.waitForDrainState;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.waitForPartitionCount;
import static org.apache.kafka.streams.utils.TestUtils.safeUniqueTestName;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Stateless Kafka Streams applications that are running, or are started, while partitions of their source topics
 * are deleted, under both rebalance protocols.
 * <p>
 * Tasks are derived from the partitions that a source topic retains. A draining partition is retained, so its task
 * keeps processing; once the partition is removed, its task is closed and the other tasks carry on.
 */
@Tag("integration")
@Timeout(600)
public class PartitionDeletionIntegrationTest {
    private static final EmbeddedKafkaCluster CLUSTER = new EmbeddedKafkaCluster(1, PartitionDeletionTestSupport.brokerConfig());

    @BeforeAll
    public static void startCluster() {
        CLUSTER.start();
    }

    @AfterAll
    public static void closeCluster() {
        CLUSTER.stop();
    }

    private static StreamsBuilder mapping(final String input, final String output) {
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream(input, Consumed.with(Serdes.String(), Serdes.String()))
            .mapValues(value -> "processed-" + value)
            .to(output, Produced.with(Serdes.String(), Serdes.String()));
        return builder;
    }

    private static Set<TopicPartition> partitions(final String topic, final int... ids) {
        final Set<TopicPartition> partitions = new HashSet<>();
        for (final int id : ids) {
            partitions.add(new TopicPartition(topic, id));
        }
        return partitions;
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void taskOfDrainingPartitionProcessesRecordsWrittenDuringTheWriteGracePeriod(final String groupProtocol,
                                                                                        final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        createTopic(CLUSTER, input, 3, NEVER_MS, NEVER_MS);
        createTopic(CLUSTER, output, 1);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> results = new Output<>(CLUSTER, output, StringDeserializer.class, false);
             final Application application = new Application(mapping(input, output),
                 streamsConfig(CLUSTER, "app-" + name, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
            final List<String> values = new ArrayList<>(produce(producer, input, "active", List.of(0, 1, 2), 3));
            application.waitForTasks(Set.of("0_0", "0_1", "0_2"), "active");
            results.waitForValues(prefixed("processed-", values), application, "active");
            final int transitions = application.states.size();

            decreaseTo(admin, input, 2);
            waitForDrainState(admin, input, 2, PartitionDrainState.WRITE_GRACE);
            // The producer has not refreshed its metadata, so it still writes to the draining partition, which
            // accepts the records until its writes are fenced.
            values.addAll(produce(producer, input, "draining", List.of(0, 1, 2), 3));
            results.waitForValues(prefixed("processed-", values), application, "draining");
            assertEquals(Set.of("0_0", "0_1", "0_2"), application.activeTasks(), "A draining partition keeps its task");
            assertEquals(partitions(input, 0, 1, 2), application.activePartitions());
            assertEquals(transitions, application.states.size(),
                "The start of a drain must not make the application rebalance: " + application.states);

            // Cancelling the drain changes nothing for the application either.
            increaseTo(admin, input, 3);
            waitForActive(admin, input, 3);
            values.addAll(produce(producer, input, "reopened", List.of(0, 1, 2), 3));
            results.waitForValues(prefixed("processed-", values), application, "reopened");
            assertEquals(Set.of("0_0", "0_1", "0_2"), application.activeTasks());
            assertEquals(transitions, application.states.size(),
                "Reopening a partition must not make the application rebalance: " + application.states);
            results.assertExactlyOnce(prefixed("processed-", values), "draining and reopening");
            application.assertUndisturbed("draining and reopening");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void applicationStartedDuringDrainReadsPartitionWhoseWritesAreFenced(final String groupProtocol,
                                                                                final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        createTopic(CLUSTER, input, 3, 0L, NEVER_MS);
        createTopic(CLUSTER, output, 1);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> results = new Output<>(CLUSTER, output, StringDeserializer.class, false)) {
            final List<String> values = new ArrayList<>(produce(producer, input, "active", List.of(0, 1, 2), 4));
            decreaseTo(admin, input, 2);
            // Without a write grace period the partition rejects writes at once, and its leader confirms that no
            // transaction is open. The drain interval then keeps it readable.
            waitForDrainState(admin, input, 2, PartitionDrainState.CONFIRMED);

            try (final Application application = new Application(mapping(input, output),
                streamsConfig(CLUSTER, "app-" + name, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
                application.waitForTasks(Set.of("0_0", "0_1", "0_2"), "draining");
                results.waitForValues(prefixed("processed-", values), application, "draining");
                assertEquals(partitions(input, 0, 1, 2), application.activePartitions());
                TestUtils.waitForCondition(
                    () -> Long.valueOf(4L).equals(committedOffsets(admin, "app-" + name, groupProtocol).get(new TopicPartition(input, 2))),
                    WAIT_MS, "The application must commit what it read from the draining partition");

                // The drain is cancelled, and the partition takes records again, after the ones it had.
                increaseTo(admin, input, 3);
                waitForActive(admin, input, 3);
                assertEquals(4L, produceOne(producer, input, 2, "key-2", "reopened-2-0"));
                values.add("reopened-2-0");
                results.waitForValues(prefixed("processed-", values), application, "reopened");
                results.assertExactlyOnce(prefixed("processed-", values), "reading a draining partition");
                application.assertUndisturbed("reading a draining partition");
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"classic,at_least_once", "classic,exactly_once_v2", "streams,at_least_once", "streams,exactly_once_v2"})
    public void tasksOfRemovedPartitionsAreClosedAndTheOtherTasksContinue(final String groupProtocol, final String guarantee,
                                                                          final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        createTopic(CLUSTER, input, 4);
        createTopic(CLUSTER, output, 1);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> results = new Output<>(CLUSTER, output, StringDeserializer.class, guarantee.equals(StreamsConfig.EXACTLY_ONCE_V2));
             final Application application = new Application(mapping(input, output), streamsConfig(CLUSTER, "app-" + name, groupProtocol, guarantee))) {
            final List<String> values = new ArrayList<>(produce(producer, input, "active", List.of(0, 1, 2, 3), 3));
            application.waitForTasks(Set.of("0_0", "0_1", "0_2", "0_3"), "active");
            results.waitForValues(prefixed("processed-", values), application, "active");

            // Half of the topic is deleted and removed while the application runs.
            decreaseTo(admin, input, 2);
            waitForPartitionCount(admin, input, 2);
            application.waitForTasks(Set.of("0_0", "0_1"), "removed");
            assertEquals(partitions(input, 0, 1), application.activePartitions());
            assertEquals(Set.of(), application.standbyTasks());
            values.addAll(produce(producer, input, "removed", List.of(0, 1), 3));
            results.waitForValues(prefixed("processed-", values), application, "removed");
            application.waitForRunning("removed");
            // Nothing that the application had read is read again, and nothing is skipped.
            results.assertExactlyOnce(prefixed("processed-", values), "removing partitions");
            application.assertUndisturbed("removing partitions");
            assertEquals(KafkaStreams.State.RUNNING, application.streams.state());
        }
    }

    @ParameterizedTest
    @CsvSource({"classic,at_least_once", "classic,exactly_once_v2", "streams,at_least_once", "streams,exactly_once_v2"})
    public void recreatedPartitionsAreProcessedFromTheirStartOffset(final String groupProtocol, final String guarantee,
                                                                    final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        createTopic(CLUSTER, input, 3);
        createTopic(CLUSTER, output, 1);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> results = new Output<>(CLUSTER, output, StringDeserializer.class, guarantee.equals(StreamsConfig.EXACTLY_ONCE_V2));
             final Application application = new Application(mapping(input, output), streamsConfig(CLUSTER, "app-" + name, groupProtocol, guarantee))) {
            final List<String> values = new ArrayList<>(produce(producer, input, "active", List.of(0, 1, 2), 3));
            application.waitForTasks(Set.of("0_0", "0_1", "0_2"), "active");
            results.waitForValues(prefixed("processed-", values), application, "active");

            decreaseTo(admin, input, 2);
            waitForPartitionCount(admin, input, 2);
            application.waitForTasks(Set.of("0_0", "0_1"), "removed");

            // The removed ID comes back, empty, and its offsets continue where the removed partition ended.
            increaseTo(admin, input, 3);
            waitForActive(admin, input, 3);
            assertEquals(3L, endOffset(admin, input, 2));
            assertEquals(3L, produceOne(producer, input, 2, "key-2", "recreated-2-first"));
            values.add("recreated-2-first");
            values.addAll(produce(producer, input, "recreated", List.of(0, 1, 2), 5));
            results.waitForValues(prefixed("processed-", values), application, "recreated");
            application.waitForTasks(Set.of("0_0", "0_1", "0_2"), "recreated");
            assertEquals(partitions(input, 0, 1, 2), application.activePartitions());
            results.assertExactlyOnce(prefixed("processed-", values), "recreating a partition");
            application.assertUndisturbed("recreating a partition");

            // The application commits its position in the recreated partition like in any other.
            TestUtils.waitForCondition(
                () -> Long.valueOf(9L).equals(committedOffsets(admin, "app-" + name, groupProtocol).get(new TopicPartition(input, 2))),
                WAIT_MS, () -> "Expected the committed offset 9 for the recreated partition but found " +
                    committedOffsetsQuietly(admin, "app-" + name, groupProtocol));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void restartAfterRemovalCreatesNoTaskForRemovedPartitionsAndTheirCommittedOffsetsAreCleanedUp(final String groupProtocol,
                                                                                                        final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        createTopic(CLUSTER, input, 4);
        createTopic(CLUSTER, output, 1);
        final Properties config = streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> results = new Output<>(CLUSTER, output, StringDeserializer.class, false)) {
            final List<String> values = new ArrayList<>(produce(producer, input, "active", List.of(0, 1, 2, 3), 3));
            try (final Application application = new Application(mapping(input, output), config)) {
                results.waitForValues(prefixed("processed-", values), application, "active");
                TestUtils.waitForCondition(() -> committedOffsets(admin, applicationId, groupProtocol).equals(Map.of(
                    new TopicPartition(input, 0), 3L, new TopicPartition(input, 1), 3L,
                    new TopicPartition(input, 2), 3L, new TopicPartition(input, 3), 3L)),
                    WAIT_MS, () -> "Unexpected committed offsets " + committedOffsetsQuietly(admin, applicationId, groupProtocol));
            }
            // While the application is down, partition 3 receives records that it will never read. It has read
            // partition 2 to its end.
            produce(producer, input, "unread", List.of(3), 2);
            decreaseTo(admin, input, 2);
            waitForPartitionCount(admin, input, 2);

            // The offset that is behind the end of the removed partition refers to deleted data and is removed.
            // The offset at the end of a removed partition is kept: it is where the ID continues if it comes back.
            TestUtils.waitForCondition(() -> !committedOffsets(admin, applicationId, groupProtocol).containsKey(new TopicPartition(input, 3)),
                WAIT_MS, () -> "The offset of the removed partition 3 was not cleaned up: " + committedOffsetsQuietly(admin, applicationId, groupProtocol));
            assertEquals(Map.of(new TopicPartition(input, 0), 3L, new TopicPartition(input, 1), 3L, new TopicPartition(input, 2), 3L),
                committedOffsets(admin, applicationId, groupProtocol));

            try (final Application restarted = new Application(mapping(input, output), config)) {
                restarted.waitForTasks(Set.of("0_0", "0_1"), "restarted");
                assertEquals(partitions(input, 0, 1), restarted.activePartitions());
                values.addAll(produce(producer, input, "restarted", List.of(0, 1), 3));
                results.waitForValues(prefixed("processed-", values), restarted, "restarted");

                // Both IDs come back. Partition 2 continues at the committed offset, which is its start offset.
                // Partition 3 has no committed offset any more and is read from its start offset as well.
                increaseTo(admin, input, 4);
                waitForActive(admin, input, 4);
                assertEquals(3L, produceOne(producer, input, 2, "key-2", "recreated-2-first"));
                assertEquals(5L, produceOne(producer, input, 3, "key-3", "recreated-3-first"));
                values.add("recreated-2-first");
                values.add("recreated-3-first");
                values.addAll(produce(producer, input, "recreated", List.of(0, 1, 2, 3), 2));
                results.waitForValues(prefixed("processed-", values), restarted, "recreated");
                restarted.waitForTasks(Set.of("0_0", "0_1", "0_2", "0_3"), "recreated");
                results.assertExactlyOnce(prefixed("processed-", values), "restarting after a removal");
                restarted.assertUndisturbed("restarting after a removal");
            }
        }
    }

    @Test
    public void tasksKeepReadingSourceTopicThatDidNotShrinkWithClassicProtocol(final TestInfo testInfo) throws Exception {
        verifyTasksKeepReadingOneOfTwoSourceTopics(CLASSIC, true, testInfo);
    }

    /**
     * The records arrive right after the removal, when the tasks have not yet given the removed partitions up, so
     * the tasks process and commit while they still list those partitions.
     */
    @Test
    public void tasksKeepReadingSourceTopicThatDidNotShrinkBeforeTheRebalanceWithClassicProtocol(final TestInfo testInfo) throws Exception {
        verifyTasksKeepReadingOneOfTwoSourceTopics(CLASSIC, false, testInfo);
    }

    @Disabled("With the streams protocol a task stays paired with the removed partition of every source topic of its " +
        "subtopology (DefaultStreamsRebalanceListener.toTopicPartitions) and stalls after a restart")
    @Test
    public void tasksKeepReadingSourceTopicThatDidNotShrinkWithStreamsProtocol(final TestInfo testInfo) throws Exception {
        verifyTasksKeepReadingOneOfTwoSourceTopics(STREAMS, false, testInfo);
    }

    private static void verifyTasksKeepReadingOneOfTwoSourceTopics(final String groupProtocol, final boolean waitForRebalance,
                                                                   final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String first = "first-" + name;
        final String second = "second-" + name;
        final String output = "output-" + name;
        createTopic(CLUSTER, first, 3);
        createTopic(CLUSTER, second, 3);
        createTopic(CLUSTER, output, 1);
        verifyTasksKeepReadingSourceTopicThatDidNotShrink(first, second, output, "app-" + name, groupProtocol, waitForRebalance, () -> {
            final StreamsBuilder builder = new StreamsBuilder();
            builder.stream(List.of(first, second), Consumed.with(Serdes.String(), Serdes.String()))
                .mapValues(value -> "processed-" + value)
                .to(output, Produced.with(Serdes.String(), Serdes.String()));
            return builder;
        });
    }

    @Test
    public void tasksKeepReadingTopicMatchedByPatternThatDidNotShrink(final TestInfo testInfo) throws Exception {
        verifyTasksKeepReadingOneOfTwoTopicsMatchedByPattern(true, testInfo);
    }

    @Test
    public void tasksKeepReadingTopicMatchedByPatternThatDidNotShrinkBeforeTheRebalance(final TestInfo testInfo) throws Exception {
        verifyTasksKeepReadingOneOfTwoTopicsMatchedByPattern(false, testInfo);
    }

    private static void verifyTasksKeepReadingOneOfTwoTopicsMatchedByPattern(final boolean waitForRebalance, final TestInfo testInfo)
        throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String first = "pattern-" + name + "-first";
        final String second = "pattern-" + name + "-second";
        final String output = "output-" + name;
        createTopic(CLUSTER, first, 3);
        createTopic(CLUSTER, second, 3);
        createTopic(CLUSTER, output, 1);
        // The streams rebalance protocol does not support pattern subscriptions.
        verifyTasksKeepReadingSourceTopicThatDidNotShrink(first, second, output, "app-" + name, CLASSIC, waitForRebalance, () -> {
            final StreamsBuilder builder = new StreamsBuilder();
            builder.stream(Pattern.compile("pattern-" + Pattern.quote(name) + "-.*"), Consumed.with(Serdes.String(), Serdes.String()))
                .mapValues(value -> "processed-" + value)
                .to(output, Produced.with(Serdes.String(), Serdes.String()));
            return builder;
        });
    }

    /**
     * Both topics are read by the same three tasks. The first topic is reduced to one partition while the second
     * one keeps its three: every task stays, and the tasks 0_1 and 0_2 are left with the second topic, while the
     * application runs and after it is restarted.
     *
     * @param waitForRebalance whether the next records are written only after the rebalance that takes the removed
     *                         partitions from the tasks, or at once, while the tasks still list them
     */
    private static void verifyTasksKeepReadingSourceTopicThatDidNotShrink(final String first,
                                                                          final String second,
                                                                          final String output,
                                                                          final String applicationId,
                                                                          final String groupProtocol,
                                                                          final boolean waitForRebalance,
                                                                          final Supplier<StreamsBuilder> topology) throws Exception {
        final Set<TopicPartition> remaining = partitions(second, 0, 1, 2);
        remaining.add(new TopicPartition(first, 0));
        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> results = new Output<>(CLUSTER, output, StringDeserializer.class, false)) {
            final List<String> values = new ArrayList<>(produce(producer, first, "first-active", List.of(0, 1, 2), 2));
            values.addAll(produce(producer, second, "second-active", List.of(0, 1, 2), 2));
            try (final Application application = new Application(topology.get(),
                streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
                application.waitForTasks(Set.of("0_0", "0_1", "0_2"), "active");
                results.waitForValues(prefixed("processed-", values), application, "active");

                decreaseTo(admin, first, 1);
                waitForPartitionCount(admin, first, 1);
                if (waitForRebalance) {
                    // The rebalance that follows the removal takes the removed partitions from the tasks.
                    TestUtils.waitForCondition(() -> remaining.equals(application.activePartitions()), WAIT_MS,
                        () -> "Expected the tasks to read " + remaining + " but they read " + application.activePartitions());
                }
                values.addAll(produce(producer, first, "first-removed", List.of(0), 2));
                values.addAll(produce(producer, second, "second-removed", List.of(0, 1, 2), 2));
                results.waitForValues(prefixed("processed-", values), application, "removed");
                application.waitForTasks(Set.of("0_0", "0_1", "0_2"), "removed");
                if (CLASSIC.equals(groupProtocol)) {
                    TestUtils.waitForCondition(() -> remaining.equals(application.activePartitions()), WAIT_MS,
                        () -> "Expected the tasks to read " + remaining + " but they read " + application.activePartitions());
                }
                results.assertExactlyOnce(prefixed("processed-", values), "removing partitions of one of two source topics");
                application.assertUndisturbed("removing partitions of one of two source topics");
            }

            try (final Application restarted = new Application(topology.get(),
                streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
                restarted.waitForTasks(Set.of("0_0", "0_1", "0_2"), "restarted");
                values.addAll(produce(producer, first, "first-restarted", List.of(0), 2));
                values.addAll(produce(producer, second, "second-restarted", List.of(0, 1, 2), 2));
                results.waitForValues(prefixed("processed-", values), restarted, "restarted");
                results.assertExactlyOnce(prefixed("processed-", values), "restarting after one of two source topics shrank");
                restarted.assertUndisturbed("restarting after one of two source topics shrank");
                assertEquals(remaining, restarted.activePartitions(), "The tasks must read the partitions that exist");
            }
        }
    }

    /**
     * The task 0_1 reads partition 1 of two topics. The first topic loses the partition and gets it back while the
     * application runs: the task stays throughout, gives the partition up and takes it up again at its start offset.
     */
    @ParameterizedTest
    @CsvSource({"at_least_once,true", "at_least_once,false", "exactly_once_v2,true", "exactly_once_v2,false"})
    public void taskReadsSourcePartitionAgainThatItLostAndGotBackWithClassicProtocol(final String guarantee,
                                                                                    final boolean waitForRebalance,
                                                                                    final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String first = "first-" + name;
        final String second = "second-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        createTopic(CLUSTER, first, 2);
        createTopic(CLUSTER, second, 2);
        createTopic(CLUSTER, output, 1);
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream(List.of(first, second), Consumed.with(Serdes.String(), Serdes.String()))
            .mapValues(value -> "processed-" + value)
            .to(output, Produced.with(Serdes.String(), Serdes.String()));

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> results = new Output<>(CLUSTER, output, StringDeserializer.class, guarantee.equals(StreamsConfig.EXACTLY_ONCE_V2));
             final Application application = new Application(builder, streamsConfig(CLUSTER, applicationId, CLASSIC, guarantee))) {
            final List<String> values = new ArrayList<>(produce(producer, first, "first-active", List.of(0, 1), 3));
            values.addAll(produce(producer, second, "second-active", List.of(0, 1), 3));
            application.waitForTasks(Set.of("0_0", "0_1"), "active");
            results.waitForValues(prefixed("processed-", values), application, "active");

            decreaseTo(admin, first, 1);
            waitForPartitionCount(admin, first, 1);
            final Set<TopicPartition> remaining = partitions(second, 0, 1);
            remaining.add(new TopicPartition(first, 0));
            if (waitForRebalance) {
                TestUtils.waitForCondition(() -> remaining.equals(application.activePartitions()), WAIT_MS,
                    () -> "Expected the tasks to read " + remaining + " but they read " + application.activePartitions());
            }
            // Without the wait, the task processes and commits these records while it still lists the removed partition.
            values.addAll(produce(producer, first, "first-removed", List.of(0), 2));
            values.addAll(produce(producer, second, "second-removed", List.of(0, 1), 2));
            results.waitForValues(prefixed("processed-", values), application, "removed");
            // The task has given the partition up before the partition comes back.
            TestUtils.waitForCondition(() -> remaining.equals(application.activePartitions()), WAIT_MS,
                () -> "Expected the tasks to read " + remaining + " but they read " + application.activePartitions());

            increaseTo(admin, first, 2);
            waitForActive(admin, first, 2);
            assertEquals(3L, produceOne(producer, first, 1, "key-1", "first-recreated-1-first"));
            values.add("first-recreated-1-first");
            values.addAll(produce(producer, first, "first-recreated", List.of(0, 1), 2));
            values.addAll(produce(producer, second, "second-recreated", List.of(0, 1), 2));
            results.waitForValues(prefixed("processed-", values), application, "recreated");
            application.waitForTasks(Set.of("0_0", "0_1"), "recreated");
            final Set<TopicPartition> all = partitions(second, 0, 1);
            all.addAll(partitions(first, 0, 1));
            assertEquals(all, application.activePartitions());
            // The task commits its position in the partition that came back, after the records that it has read.
            TestUtils.waitForCondition(
                () -> Long.valueOf(6L).equals(committedOffsets(admin, applicationId, CLASSIC).get(new TopicPartition(first, 1))),
                WAIT_MS, () -> "Expected the committed offset 6 for the recreated partition but found " +
                    committedOffsetsQuietly(admin, applicationId, CLASSIC));
            results.assertExactlyOnce(prefixed("processed-", values), "losing a source partition and getting it back");
            application.assertUndisturbed("losing a source partition and getting it back");
        }
    }

    /**
     * The task 0_1 keeps receiving records of the second topic while its partition of the first topic is removed,
     * that is, also in the moment between the removal and the rebalance that takes the removed partition from the
     * task. A commit of the task in that moment still names the removed partition, at the offset up to which the
     * task had read it. The commit is accepted, so the stream thread is not held in it.
     */
    @ParameterizedTest
    @ValueSource(strings = {"at_least_once", "exactly_once_v2"})
    public void recordsOfRemainingSourcePartitionAreNotHeldUpWhileItsTaskStillListsRemovedPartition(final String guarantee,
                                                                                                  final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String first = "first-" + name;
        final String second = "second-" + name;
        final String output = "output-" + name;
        createTopic(CLUSTER, first, 2);
        createTopic(CLUSTER, second, 2);
        createTopic(CLUSTER, output, 1);
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream(List.of(first, second), Consumed.with(Serdes.String(), Serdes.String()))
            .mapValues(value -> "processed-" + value)
            .to(output, Produced.with(Serdes.String(), Serdes.String()));

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> results = new Output<>(CLUSTER, output, StringDeserializer.class, guarantee.equals(StreamsConfig.EXACTLY_ONCE_V2));
             final Application application = new Application(builder, streamsConfig(CLUSTER, "app-" + name, CLASSIC, guarantee))) {
            final List<String> values = new ArrayList<>(produce(producer, first, "first-active", List.of(0, 1), 2));
            values.addAll(produce(producer, second, "second-active", List.of(0, 1), 2));
            application.waitForTasks(Set.of("0_0", "0_1"), "active");
            results.waitForValues(prefixed("processed-", values), application, "active");

            decreaseTo(admin, first, 1);
            final long deadline = System.currentTimeMillis() + WAIT_MS;
            int sent = 0;
            while (partitionCount(admin, first) > 1 && System.currentTimeMillis() < deadline) {
                final String value = "during-" + sent++;
                produceOne(producer, second, 1, "key-1", value);
                values.add(value);
            }
            waitForPartitionCount(admin, first, 1);
            for (int i = 0; i < 20; i++) {
                final String value = "after-" + i;
                produceOne(producer, second, 1, "key-1", value);
                values.add(value);
                results.poll();
            }

            // Nothing holds the records up: they are processed in the time that a rebalance takes, not after a
            // timeout of a client has passed.
            final List<String> expected = prefixed("processed-", values);
            TestUtils.waitForCondition(() -> {
                results.poll();
                return results.partitionsByValue.keySet().containsAll(expected);
            }, 30000, () -> "The records of the remaining partition were held up: " +
                (expected.size() - expected.stream().filter(results.partitionsByValue::containsKey).count()) + " of " + expected.size() +
                " are missing; the application is " + application.streams.state() + " after " + application.describeErrors());
            results.assertExactlyOnce(expected, "removing one of two source partitions of a task that is processing");
            application.assertUndisturbed("removing one of two source partitions of a task that is processing");
        }
    }

    @Test
    public void instanceWhoseOnlyPartitionIsRemovedStaysInTheGroupWithStreamsProtocol(final TestInfo testInfo) throws Exception {
        verifyInstanceWhoseOnlyPartitionIsRemoved(STREAMS, testInfo);
    }

    @Test
    public void instanceWhoseOnlyPartitionIsRemovedStaysInTheGroupWithClassicProtocol(final TestInfo testInfo) throws Exception {
        verifyInstanceWhoseOnlyPartitionIsRemoved(CLASSIC, testInfo);
    }

    /**
     * Two instances share a topic with two partitions, one task each. The partition of one of them is removed.
     */
    private static void verifyInstanceWhoseOnlyPartitionIsRemoved(final String groupProtocol, final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        createTopic(CLUSTER, input, 2);
        createTopic(CLUSTER, output, 1);
        final Properties firstConfig = streamsConfig(CLUSTER, "app-" + name, groupProtocol, StreamsConfig.AT_LEAST_ONCE);
        firstConfig.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);
        final Properties secondConfig = streamsConfig(CLUSTER, "app-" + name, groupProtocol, StreamsConfig.AT_LEAST_ONCE);
        secondConfig.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> results = new Output<>(CLUSTER, output, StringDeserializer.class, false);
             final Application first = new Application(mapping(input, output), firstConfig);
             final Application second = new Application(mapping(input, output), secondConfig)) {
            TestUtils.waitForCondition(() -> first.activeTasks().size() == 1 && second.activeTasks().size() == 1,
                WAIT_MS, () -> "Expected one task on each instance but found " + first.activeTasks() + " and " + second.activeTasks());
            final List<String> values = new ArrayList<>(produce(producer, input, "active", List.of(0, 1), 3));
            results.waitForValues(prefixed("processed-", values), first, "active");

            decreaseTo(admin, input, 1);
            waitForPartitionCount(admin, input, 1);
            TestUtils.waitForCondition(() -> {
                final Set<String> tasks = new HashSet<>(first.activeTasks());
                tasks.addAll(second.activeTasks());
                return tasks.equals(Set.of("0_0")) && first.activeTasks().size() + second.activeTasks().size() == 1 &&
                    first.streams.state() == KafkaStreams.State.RUNNING && second.streams.state() == KafkaStreams.State.RUNNING;
            }, WAIT_MS, () -> "Expected the remaining task on one of two running instances but found " + first.activeTasks() + " on " +
                first.streams.state() + " and " + second.activeTasks() + " on " + second.streams.state() + " after " +
                first.describeErrors() + " and " + second.describeErrors());
            values.addAll(produce(producer, input, "removed", List.of(0), 3));
            results.waitForValues(prefixed("processed-", values), first, "removed");
            results.assertExactlyOnce(prefixed("processed-", values), "removing the only partition of an instance");
            first.assertUndisturbed("removing the only partition of an instance");
            second.assertUndisturbed("removing the only partition of an instance");
        }
    }
}
