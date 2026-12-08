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
import org.apache.kafka.clients.admin.PartitionsToDelete;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.PartitionDrainState;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.integration.PartitionDeletionTestSupport.Application;
import org.apache.kafka.streams.integration.PartitionDeletionTestSupport.Output;
import org.apache.kafka.streams.integration.utils.EmbeddedKafkaCluster;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;

import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.NEVER_MS;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.STREAMS;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.WAIT_MS;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.alterDrainConfigs;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.assertFails;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.createTopic;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.decreaseCompactedTo;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.decreaseTo;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.drainStates;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.endOffset;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.increaseTo;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.partitionCount;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.produce;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.produceOne;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.producer;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.streamsConfig;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.taskDirectories;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.waitForActive;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.waitForCounts;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.waitForDrainState;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.waitForPartitionCount;
import static org.apache.kafka.streams.utils.TestUtils.safeUniqueTestName;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Stateful Kafka Streams applications whose source topics, changelog topics or global topics lose partitions,
 * under both rebalance protocols.
 * <p>
 * State is kept per task. The tasks of the partitions that remain keep their state stores, their standby tasks and
 * their changelog partitions. The state of a removed task is not migrated: its changelog partition stays where it
 * is, and a task that is created for the same partition ID later finds it there.
 */
@Tag("integration")
@Timeout(600)
public class PartitionDeletionStateIntegrationTest {
    private static final EmbeddedKafkaCluster CLUSTER =
        new EmbeddedKafkaCluster(1, PartitionDeletionTestSupport.brokerConfigWithImmediateDrains());

    @BeforeAll
    public static void startCluster() {
        CLUSTER.start();
    }

    @AfterAll
    public static void closeCluster() {
        CLUSTER.stop();
    }

    /**
     * Counts the records of each key in the store "counts" and writes every new count to the output.
     */
    private static StreamsBuilder counting(final String input, final String output) {
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream(input, Consumed.with(Serdes.String(), Serdes.String()))
            .groupByKey()
            .count(Materialized.as("counts"))
            .toStream()
            .to(output, Produced.with(Serdes.String(), Serdes.Long()));
        return builder;
    }

    private static Set<String> union(final Set<String> first, final Set<String> second) {
        final Set<String> union = new TreeSet<>(first);
        union.addAll(second);
        return union;
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void remainingTasksKeepTheirStateAndTheChangelogKeepsThePartitionOfTheRemovedTask(final String groupProtocol,
                                                                                            final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        final String changelog = applicationId + "-counts-changelog";
        createTopic(CLUSTER, input, 3);
        createTopic(CLUSTER, output, 1);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<Long> counts = new Output<>(CLUSTER, output, LongDeserializer.class, false)) {
            try (final Application application = new Application(counting(input, output),
                streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
                produce(producer, input, "active", List.of(0, 1, 2), 2);
                waitForCounts(counts, Map.of("key-0", 2L, "key-1", 2L, "key-2", 2L), application);
                assertEquals(3, partitionCount(admin, changelog));
                final long removedTaskChangelogEnd = endOffset(admin, changelog, 2);

                decreaseTo(admin, input, 2);
                waitForPartitionCount(admin, input, 2);
                application.waitForTasks(Set.of("0_0", "0_1"), "removed");
                // The counts go on from where they were: the remaining tasks did not lose or rebuild their state.
                produce(producer, input, "removed", List.of(0, 1), 1);
                waitForCounts(counts, Map.of("key-0", 3L, "key-1", 3L), application);
                application.assertUndisturbed("removing a source partition");
                assertEquals(2L, counts.latest.get("key-2"), "Nothing is written for the key of the removed task");
                // The changelog is an internal topic of the application; nothing deletes its partition.
                assertEquals(3, partitionCount(admin, changelog));
                assertEquals(List.of(PartitionDrainState.NOT_DRAINING, PartitionDrainState.NOT_DRAINING, PartitionDrainState.NOT_DRAINING),
                    drainStates(admin, changelog));
                assertEquals(removedTaskChangelogEnd, endOffset(admin, changelog, 2));
            }

            // A restart with an empty state directory validates the internal topics, accepts the surplus
            // changelog partition and restores the remaining tasks from the changelog.
            try (final Application restarted = new Application(counting(input, output),
                streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
                restarted.waitForTasks(Set.of("0_0", "0_1"), "restarted");
                produce(producer, input, "restarted", List.of(0, 1), 1);
                waitForCounts(counts, Map.of("key-0", 4L, "key-1", 4L), restarted);
                restarted.assertUndisturbed("restarting with a surplus changelog partition");
                assertEquals(3, partitionCount(admin, changelog));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void localStateOfRemovedTaskIsCleanedUpAndRestartKeepsTheStateOfTheOtherTasks(final String groupProtocol,
                                                                                        final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        createTopic(CLUSTER, input, 3);
        createTopic(CLUSTER, output, 1);
        final Properties config = streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE);
        config.put(StreamsConfig.STATE_CLEANUP_DELAY_MS_CONFIG, 2000L);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<Long> counts = new Output<>(CLUSTER, output, LongDeserializer.class, false)) {
            try (final Application application = new Application(counting(input, output), config)) {
                produce(producer, input, "active", List.of(0, 1, 2), 2);
                waitForCounts(counts, Map.of("key-0", 2L, "key-1", 2L, "key-2", 2L), application);
                assertEquals(Set.of("0_0", "0_1", "0_2"), taskDirectories(config));
            }
            // The application is down when the partition is removed, so its state directory still holds the
            // state of the task that will not come back.
            decreaseTo(admin, input, 2);
            waitForPartitionCount(admin, input, 2);
            assertEquals(Set.of("0_0", "0_1", "0_2"), taskDirectories(config));

            try (final Application restarted = new Application(counting(input, output), config)) {
                restarted.waitForTasks(Set.of("0_0", "0_1"), "restarted");
                produce(producer, input, "restarted", List.of(0, 1), 1);
                waitForCounts(counts, Map.of("key-0", 3L, "key-1", 3L), restarted);
                // The directory of the removed task belongs to no task and is deleted like that of any task
                // that the instance no longer hosts, once the cleanup delay has passed.
                TestUtils.waitForCondition(() -> taskDirectories(config).equals(Set.of("0_0", "0_1")), WAIT_MS,
                    () -> "Expected the state directories of the remaining tasks only but found " + taskDirectories(config));
                produce(producer, input, "cleaned", List.of(0, 1), 1);
                waitForCounts(counts, Map.of("key-0", 4L, "key-1", 4L), restarted);
                restarted.assertUndisturbed("restarting with the state directory of a removed task");
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void standbyTasksOfRemovedPartitionsAreClosed(final String groupProtocol, final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        createTopic(CLUSTER, input, 4);
        createTopic(CLUSTER, output, 1);
        if (STREAMS.equals(groupProtocol)) {
            CLUSTER.setGroupStandbyReplicas(applicationId, 1);
        }

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<Long> counts = new Output<>(CLUSTER, output, LongDeserializer.class, false);
             final Application first = new Application(counting(input, output), instanceConfig(applicationId, groupProtocol));
             final Application second = new Application(counting(input, output), instanceConfig(applicationId, groupProtocol))) {
            final Set<String> allTasks = Set.of("0_0", "0_1", "0_2", "0_3");
            TestUtils.waitForCondition(() -> union(first.activeTasks(), second.activeTasks()).equals(allTasks) &&
                    union(first.standbyTasks(), second.standbyTasks()).equals(allTasks) &&
                    first.activeTasks().size() == 2 && second.activeTasks().size() == 2,
                WAIT_MS, () -> "Expected two active and two standby tasks on each instance but found " + describe(first, second));
            produce(producer, input, "active", List.of(0, 1, 2, 3), 2);
            waitForCounts(counts, Map.of("key-0", 2L, "key-1", 2L, "key-2", 2L, "key-3", 2L), first);

            // Each instance hosts two active tasks, so both keep at least one of them when the last partition goes.
            decreaseTo(admin, input, 3);
            waitForPartitionCount(admin, input, 3);
            final Set<String> remainingTasks = Set.of("0_0", "0_1", "0_2");
            TestUtils.waitForCondition(() -> union(first.activeTasks(), second.activeTasks()).equals(remainingTasks) &&
                    union(first.standbyTasks(), second.standbyTasks()).equals(remainingTasks),
                WAIT_MS, () -> "Expected the active and standby tasks of the remaining partitions but found " + describe(first, second));
            first.waitForRunning("removed");
            second.waitForRunning("removed");

            produce(producer, input, "removed", List.of(0, 1, 2), 1);
            waitForCounts(counts, Map.of("key-0", 3L, "key-1", 3L, "key-2", 3L), first);
            first.assertUndisturbed("removing a partition with standby tasks");
            second.assertUndisturbed("removing a partition with standby tasks");
        }
    }

    private static Properties instanceConfig(final String applicationId, final String groupProtocol) {
        final Properties config = streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE);
        config.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);
        if (!STREAMS.equals(groupProtocol)) {
            config.put(StreamsConfig.NUM_STANDBY_REPLICAS_CONFIG, 1);
        }
        return config;
    }

    private static String describe(final Application first, final Application second) {
        return "active " + first.activeTasks() + " and " + second.activeTasks() + ", standby " + first.standbyTasks() +
            " and " + second.standbyTasks() + ", states " + first.streams.state() + " and " + second.streams.state() +
            ", errors " + first.describeErrors() + " and " + second.describeErrors();
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void taskOfRecreatedPartitionContinuesWithTheStateThatItsChangelogPartitionHolds(final String groupProtocol,
                                                                                           final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        final String changelog = applicationId + "-counts-changelog";
        createTopic(CLUSTER, input, 3);
        createTopic(CLUSTER, output, 1);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<Long> counts = new Output<>(CLUSTER, output, LongDeserializer.class, false);
             final Application application = new Application(counting(input, output),
                 streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
            produce(producer, input, "active", List.of(0, 1, 2), 2);
            waitForCounts(counts, Map.of("key-0", 2L, "key-1", 2L, "key-2", 2L), application);

            decreaseTo(admin, input, 2);
            waitForPartitionCount(admin, input, 2);
            application.waitForTasks(Set.of("0_0", "0_1"), "removed");
            produce(producer, input, "removed", List.of(0, 1), 1);
            waitForCounts(counts, Map.of("key-0", 3L, "key-1", 3L), application);

            // The ID comes back. The state of the removed task was not migrated and not deleted: its changelog
            // partition is still there, so the task of the recreated partition counts on from it.
            increaseTo(admin, input, 3);
            waitForActive(admin, input, 3);
            assertEquals(2L, produceOne(producer, input, 2, "key-2", "recreated-2-0"));
            waitForCounts(counts, Map.of("key-2", 3L), application);
            application.waitForTasks(Set.of("0_0", "0_1", "0_2"), "recreated");
            produce(producer, input, "recreated", List.of(0, 1, 2), 1);
            waitForCounts(counts, Map.of("key-0", 4L, "key-1", 4L, "key-2", 4L), application);
            assertEquals(3, partitionCount(admin, changelog));
            application.assertUndisturbed("recreating the partition of a stateful task");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void surplusChangelogPartitionCanBeDeletedOnceItsTaskIsGone(final String groupProtocol, final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        final String changelog = applicationId + "-counts-changelog";
        createTopic(CLUSTER, input, 3);
        createTopic(CLUSTER, output, 1);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<Long> counts = new Output<>(CLUSTER, output, LongDeserializer.class, false)) {
            try (final Application application = new Application(counting(input, output),
                streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
                produce(producer, input, "active", List.of(0, 1, 2), 2);
                waitForCounts(counts, Map.of("key-0", 2L, "key-1", 2L, "key-2", 2L), application);
                decreaseTo(admin, input, 2);
                waitForPartitionCount(admin, input, 2);
                application.waitForTasks(Set.of("0_0", "0_1"), "removed");

                // A changelog is compacted: deleting one of its partitions deletes the latest value of every
                // key in it, so the request has to say that this is intended.
                final InvalidRequestException rejected = assertFails(InvalidRequestException.class,
                    admin.deletePartitions(Map.of(changelog, PartitionsToDelete.decreaseTo(2))).all());
                assertTrue(rejected.getMessage().contains("compact"), rejected.getMessage());
                assertEquals(List.of(PartitionDrainState.NOT_DRAINING, PartitionDrainState.NOT_DRAINING, PartitionDrainState.NOT_DRAINING),
                    drainStates(admin, changelog));

                decreaseCompactedTo(admin, changelog, 2);
                waitForPartitionCount(admin, changelog, 2);
                // No task writes to the removed changelog partition, so the application does not notice.
                produce(producer, input, "changelog-shrunk", List.of(0, 1), 1);
                waitForCounts(counts, Map.of("key-0", 3L, "key-1", 3L), application);
                application.assertUndisturbed("deleting a surplus changelog partition");
                assertEquals(Set.of("0_0", "0_1"), application.activeTasks());
            }

            // The changelog now has exactly as many partitions as there are tasks, and the application starts.
            try (final Application restarted = new Application(counting(input, output),
                streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
                restarted.waitForTasks(Set.of("0_0", "0_1"), "restarted");
                produce(producer, input, "restarted", List.of(0, 1), 1);
                waitForCounts(counts, Map.of("key-0", 4L, "key-1", 4L), restarted);
                restarted.assertUndisturbed("restarting after deleting a surplus changelog partition");
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void taskWhoseChangelogPartitionDrainsKeepsRunningInTheWriteGracePeriod(final String groupProtocol,
                                                                                  final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        final String changelog = applicationId + "-counts-changelog";
        createTopic(CLUSTER, input, 3);
        createTopic(CLUSTER, output, 1);
        // The producer of the application keeps its default max.block.ms of one minute. A changelog write that
        // waited for the draining partition to be offered again would hold its task for that long, and the counts
        // below would not be reached in time.
        final Properties config = streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<Long> counts = new Output<>(CLUSTER, output, LongDeserializer.class, false);
             final Application application = new Application(counting(input, output), config)) {
            produce(producer, input, "active", List.of(0, 1, 2), 2);
            waitForCounts(counts, Map.of("key-0", 2L, "key-1", 2L, "key-2", 2L), application);

            // An operator deletes a changelog partition that a task still uses, which applications do not
            // support, and notices during the write grace period.
            alterDrainConfigs(admin, changelog, NEVER_MS, NEVER_MS);
            decreaseCompactedTo(admin, changelog, 2);
            waitForDrainState(admin, changelog, 2, PartitionDrainState.WRITE_GRACE);
            produce(producer, input, "draining", List.of(0, 1, 2), 1);
            // The task keeps receiving records for longer than the producer of the application takes to refresh
            // its metadata, so that some of them are processed after the producer has learned of the drain.
            for (int i = 0; i < 10; i++) {
                produceOne(producer, input, 2, "key-2", "draining-2-more-" + i);
                for (int polls = 0; polls < 3; polls++) {
                    counts.poll();
                }
            }
            // Every changelog write names its partition. The draining partition still accepts writes, so the task
            // counts every record once, as the tasks of the other partitions do.
            waitForCounts(counts, Map.of("key-0", 3L, "key-1", 3L, "key-2", 13L), application);
            assertEquals(PartitionDrainState.WRITE_GRACE, drainStates(admin, changelog).get(2));
            application.assertUndisturbed("writing to a changelog partition in its write grace period");

            increaseTo(admin, changelog, 3);
            waitForActive(admin, changelog, 3);
            produce(producer, input, "reopened", List.of(0, 1, 2), 1);
            waitForCounts(counts, Map.of("key-0", 4L, "key-1", 4L, "key-2", 14L), application);
            application.waitForTasks(Set.of("0_0", "0_1", "0_2"), "reopened");
            application.assertUndisturbed("draining and reopening a changelog partition");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void globalTableFollowsItsTopicThroughRemovalAndRecreation(final String groupProtocol, final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String global = "global-" + name;
        final String input = "input-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        createTopic(CLUSTER, global, 3);
        createTopic(CLUSTER, input, 1);
        createTopic(CLUSTER, output, 1);
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream(input, Consumed.with(Serdes.String(), Serdes.String()))
            .join(builder.globalTable(global, Consumed.with(Serdes.String(), Serdes.String()), Materialized.as("global-store")),
                (key, value) -> key, (value, tableValue) -> value + "+" + tableValue)
            .to(output, Produced.with(Serdes.String(), Serdes.String()));

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> results = new Output<>(CLUSTER, output, StringDeserializer.class, false)) {
            produceOne(producer, global, 0, "g0", "zero");
            produceOne(producer, global, 1, "g1", "one");
            produceOne(producer, global, 2, "g2", "two");
            try (final Application application = new Application(builder,
                streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
                produceOne(producer, input, 0, "g0", "in-1");
                produceOne(producer, input, 0, "g2", "in-2");
                results.waitForValues(List.of("in-1+zero", "in-2+two"), application, "active");

                // The global topic loses its tail. The table keeps following the partitions that are left.
                decreaseTo(admin, global, 2);
                waitForPartitionCount(admin, global, 2);
                produceOne(producer, global, 0, "g0", "zero-updated");
                waitForJoin(producer, input, results, application, "g0", "removed", "zero-updated");
                produceOne(producer, input, 0, "g1", "in-4");
                results.waitForValues(List.of("in-4+one"), application, "removed");
                application.assertUndisturbed("removing a partition of the global topic");
                application.waitForRunning("removed");

                // The removed ID comes back, empty, at the offset where the table stopped reading it. The table
                // continues with the first new record.
                increaseTo(admin, global, 3);
                waitForActive(admin, global, 3);
                assertEquals(1L, produceOne(producer, global, 2, "g2", "two-recreated"));
                assertEquals(2L, produceOne(producer, global, 2, "g2", "two-recreated-again"));
                waitForJoin(producer, input, results, application, "g2", "recreated", "two-recreated-again");
                application.assertUndisturbed("recreating a partition of the global topic");
            }
            // A restart with an empty state directory rebuilds the table from the topic as it is now.
            try (final Application restarted = new Application(builder,
                streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
                produceOne(producer, input, 0, "g2", "in-6");
                produceOne(producer, input, 0, "g0", "in-7");
                results.waitForValues(List.of("in-6+two-recreated-again", "in-7+zero-updated"), restarted, "restarted");
                restarted.assertUndisturbed("restarting after the global topic changed");
            }
        }
    }

    /**
     * Send records with the given key to the input until one of them has been joined with the expected value of
     * the global table, which the table reads on a thread of its own.
     */
    private static void waitForJoin(final KafkaProducer<String, String> producer, final String input, final Output<String> results,
                                    final Application application, final String key, final String phase,
                                    final String expectedTableValue) throws Exception {
        final int[] attempt = new int[1];
        TestUtils.waitForCondition(() -> {
            final String value = phase + "-probe-" + attempt[0]++;
            produceOne(producer, input, 0, key, value);
            results.poll();
            return results.partitionsByValue.keySet().stream()
                .anyMatch(joined -> joined.startsWith(phase + "-probe-") && joined.endsWith("+" + expectedTableValue));
        }, 60000, 250, () -> "The global table did not show " + expectedTableValue + " for " + key + " while " + phase +
            "; the application is " + application.streams.state() + " after " + application.describeErrors());
    }
}
