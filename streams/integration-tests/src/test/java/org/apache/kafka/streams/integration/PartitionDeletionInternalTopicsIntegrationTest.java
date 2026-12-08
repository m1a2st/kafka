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
import org.apache.kafka.clients.producer.ProducerRecord;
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
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.StreamJoined;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.STREAMS;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.assertFails;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.createTopic;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.decreaseCompactedTo;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.decreaseTo;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.drainStates;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.partitionCount;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.produce;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.produceOne;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.producer;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.streamsConfig;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.waitForCounts;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.waitForError;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.waitForPartitionCount;
import static org.apache.kafka.streams.utils.TestUtils.safeUniqueTestName;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Kafka Streams applications whose internal topics no longer fit their topology after partitions were deleted:
 * repartition topics must have exactly the partition count that their sources give them, changelog topics must
 * cover every task, and the inputs of a join must have the same partition count.
 * <p>
 * An application does not repair such a mismatch. It reports it, naming the topic, when the group rebalances
 * and when it is started, under both rebalance protocols.
 */
@Tag("integration")
@Timeout(600)
public class PartitionDeletionInternalTopicsIntegrationTest {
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
     * Counts the records by the first letter of their value, which sends them through a repartition topic that
     * the application creates with as many partitions as its source has at the time.
     */
    private static StreamsBuilder countingByLetter(final String input, final String output) {
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream(input, Consumed.with(Serdes.String(), Serdes.String()))
            .selectKey((key, value) -> value.substring(0, 1))
            .groupByKey()
            .count(Materialized.as("by-letter"))
            .toStream()
            .to(output, Produced.with(Serdes.String(), Serdes.Long()));
        return builder;
    }

    private static StreamsBuilder counting(final String input, final String output) {
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream(input, Consumed.with(Serdes.String(), Serdes.String()))
            .groupByKey()
            .count(Materialized.as("counts"))
            .toStream()
            .to(output, Produced.with(Serdes.String(), Serdes.Long()));
        return builder;
    }

    /**
     * What each protocol says about an internal topic with the wrong partition count: the classic assignor of the
     * group leader, and the group coordinator of the streams protocol.
     */
    private static String mismatch(final String groupProtocol, final int expected, final int actual) {
        return STREAMS.equals(groupProtocol) ?
            "expected " + expected + ", found " + actual :
            "expected: " + expected + "; actual: " + actual;
    }

    private static void assertMentions(final Throwable error, final String text) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (String.valueOf(cause.getMessage()).contains(text)) {
                return;
            }
        }
        throw new AssertionError("Expected " + error + " to mention " + text, error);
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void repartitionTopicNoLongerFitsAfterTheSourceShrinksUntilTheApplicationIsReset(final String groupProtocol,
                                                                                          final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        final String outputAfterReset = "output-reset-" + name;
        final String applicationId = "app-" + name;
        final String repartition = applicationId + "-by-letter-repartition";
        createTopic(CLUSTER, input, 3);
        createTopic(CLUSTER, output, 1);
        createTopic(CLUSTER, outputAfterReset, 1);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<Long> counts = new Output<>(CLUSTER, output, LongDeserializer.class, false);
             final Output<Long> countsAfterReset = new Output<>(CLUSTER, outputAfterReset, LongDeserializer.class, false)) {
            try (final Application application = new Application(countingByLetter(input, output),
                streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
                for (final int partition : List.of(0, 1, 2)) {
                    produceOne(producer, input, partition, "key", "a-" + partition);
                }
                waitForCounts(counts, Map.of("a", 3L), application);
                assertEquals(3, partitionCount(admin, repartition));

                // The removal makes the group rebalance, and the rebalance finds a repartition topic with more
                // partitions than its source now gives it.
                decreaseTo(admin, input, 2);
                waitForPartitionCount(admin, input, 2);
                final Throwable error = waitForError(application, repartition, "rebalancing after the removal");
                assertMentions(error, mismatch(groupProtocol, 2, 3));
                assertEquals(3, partitionCount(admin, repartition), "The application must not change the topic itself");
            }

            // A restart finds the same mismatch and names the topic instead of processing with partitions
            // that do not line up.
            try (final Application restarted = new Application(countingByLetter(input, output).build(),
                streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE), false)) {
                final Throwable error = waitForError(restarted, repartition, "restarting after the removal");
                assertMentions(error, mismatch(groupProtocol, 2, 3));
            }

            // Under a new application ID the internal topics are created for the source as it is now, and the
            // application starts again from the records that the source still has.
            final String resetId = applicationId + "-reset";
            try (final Application reset = new Application(countingByLetter(input, outputAfterReset),
                streamsConfig(CLUSTER, resetId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
                produceOne(producer, input, 1, "key", "a-after-reset");
                waitForCounts(countsAfterReset, Map.of("a", 3L), reset);
                assertEquals(2, partitionCount(admin, resetId + "-by-letter-repartition"));
                assertEquals(2, partitionCount(admin, resetId + "-by-letter-changelog"));
                reset.assertUndisturbed("running under a new application ID");
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void repartitionTopicThatLosesPartitionsIsReported(final String groupProtocol, final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        final String repartition = applicationId + "-by-letter-repartition";
        createTopic(CLUSTER, input, 3);
        createTopic(CLUSTER, output, 1);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<Long> counts = new Output<>(CLUSTER, output, LongDeserializer.class, false);
             final Application application = new Application(countingByLetter(input, output),
                 streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
            for (final int partition : List.of(0, 1, 2)) {
                produceOne(producer, input, partition, "key", "a-" + partition);
            }
            waitForCounts(counts, Map.of("a", 3L), application);

            // An operator deletes a partition of a topic that the application manages, which applications do
            // not support. The application reads the topic, so its group rebalances when the partition goes.
            decreaseTo(admin, repartition, 2);
            waitForPartitionCount(admin, repartition, 2);
            final Throwable error = waitForError(application, repartition, "rebalancing after the removal");
            assertMentions(error, mismatch(groupProtocol, 3, 2));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void changelogThatLostThePartitionOfATaskIsReportedWhenTheApplicationStarts(final String groupProtocol,
                                                                                     final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        final String changelog = applicationId + "-counts-changelog";
        createTopic(CLUSTER, input, 3);
        createTopic(CLUSTER, output, 1);
        final Properties config = streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<Long> counts = new Output<>(CLUSTER, output, LongDeserializer.class, false)) {
            try (final Application application = new Application(counting(input, output), config)) {
                produce(producer, input, "active", List.of(0, 1, 2), 2);
                waitForCounts(counts, Map.of("key-0", 2L, "key-1", 2L, "key-2", 2L), application);
                assertEquals(3, partitionCount(admin, changelog));
            }

            // The changelog is compacted, so the request has to allow the deletion explicitly.
            final InvalidRequestException rejected = assertFails(InvalidRequestException.class,
                admin.deletePartitions(Map.of(changelog, PartitionsToDelete.decreaseTo(2))).all());
            assertTrue(rejected.getMessage().contains("compact"), rejected.getMessage());
            assertEquals(List.of(PartitionDrainState.NOT_DRAINING, PartitionDrainState.NOT_DRAINING, PartitionDrainState.NOT_DRAINING),
                drainStates(admin, changelog));
            decreaseCompactedTo(admin, changelog, 2);
            waitForPartitionCount(admin, changelog, 2);

            // The source still has three partitions, so there are three tasks, and the changelog covers two.
            try (final Application restarted = new Application(counting(input, output).build(), config, false)) {
                final Throwable error = waitForError(restarted, changelog, "starting with a changelog that is too small");
                assertMentions(error, mismatch(groupProtocol, 3, 2));
                assertEquals(2, partitionCount(admin, changelog), "The application must not create the missing partition");
            }
        }
    }

    private static StreamsBuilder joining(final String left, final String right, final String output, final boolean repartitionLeft) {
        final StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> leftStream = builder.stream(left, Consumed.with(Serdes.String(), Serdes.String()));
        if (repartitionLeft) {
            leftStream = leftStream.selectKey((key, value) -> key);
        }
        final KStream<String, String> rightStream = builder.stream(right, Consumed.with(Serdes.String(), Serdes.String()));
        leftStream.join(rightStream, (leftValue, rightValue) -> leftValue + "+" + rightValue,
                JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(10)),
                StreamJoined.<String, String, String>as("join").withKeySerde(Serdes.String()).withValueSerde(Serdes.String())
                    .withOtherValueSerde(Serdes.String()))
            .to(output, Produced.with(Serdes.String(), Serdes.String()));
        return builder;
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void joinWithRepartitionedSideIsReportedWhenOnlyTheOtherInputShrinks(final String groupProtocol, final TestInfo testInfo)
        throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String left = "left-" + name;
        final String right = "right-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        createTopic(CLUSTER, left, 3);
        createTopic(CLUSTER, right, 3);
        createTopic(CLUSTER, output, 1);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> results = new Output<>(CLUSTER, output, StringDeserializer.class, false);
             final Application application = new Application(joining(left, right, output, true),
                 streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
            // The left record reaches the join through the repartition topic, in the partition of its key, so
            // the right record has to be in the partition of its key as well.
            producer.send(new ProducerRecord<>(right, "k", "right")).get(30, TimeUnit.SECONDS);
            produceOne(producer, left, 0, "k", "left");
            results.waitForValues(List.of("left+right"), application, "active");

            // The repartition topic of the left side is joined with the right topic and has to follow its
            // partition count, which it no longer does once the right topic has shrunk.
            decreaseTo(admin, right, 2);
            waitForPartitionCount(admin, right, 2);
            final Throwable error = waitForError(application, "-repartition", "rebalancing after one join input shrank");
            assertMentions(error, mismatch(groupProtocol, 2, 3));
        }
    }

    @Test
    public void joinOfTwoTopicsIsReportedByTheStreamsProtocolWhenOnlyOneOfThemShrinks(final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String left = "left-" + name;
        final String right = "right-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        createTopic(CLUSTER, left, 3);
        createTopic(CLUSTER, right, 3);
        createTopic(CLUSTER, output, 1);

        // The classic assignor checks the co-partitioning of a join only in a topology with repartition topics,
        // so this is the streams protocol, in which the group coordinator checks it on every change of the topics.
        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> results = new Output<>(CLUSTER, output, StringDeserializer.class, false);
             final Application application = new Application(joining(left, right, output, false),
                 streamsConfig(CLUSTER, applicationId, STREAMS, StreamsConfig.AT_LEAST_ONCE))) {
            produceOne(producer, right, 0, "k", "right");
            produceOne(producer, left, 0, "k", "left");
            results.waitForValues(List.of("left+right"), application, "active");

            decreaseTo(admin, right, 2);
            waitForPartitionCount(admin, right, 2);
            final Throwable error = waitForError(application, "do not have the same number of partitions",
                "rebalancing after one join input shrank");
            assertMentions(error, left);
            assertMentions(error, right);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void joinKeepsRunningWhenBothInputsShrinkToTheSamePartitionCount(final String groupProtocol, final TestInfo testInfo)
        throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String left = "left-" + name;
        final String right = "right-" + name;
        final String output = "output-" + name;
        final String applicationId = "app-" + name;
        createTopic(CLUSTER, left, 3);
        createTopic(CLUSTER, right, 3);
        createTopic(CLUSTER, output, 1);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> results = new Output<>(CLUSTER, output, StringDeserializer.class, false);
             final Application application = new Application(joining(left, right, output, false),
                 streamsConfig(CLUSTER, applicationId, groupProtocol, StreamsConfig.AT_LEAST_ONCE))) {
            produceOne(producer, right, 0, "k", "right");
            produceOne(producer, left, 0, "k", "left");
            results.waitForValues(List.of("left+right"), application, "active");

            // Both inputs are reduced in one request, as the operator of a join has to do.
            admin.deletePartitions(Map.of(left, PartitionsToDelete.decreaseTo(2), right, PartitionsToDelete.decreaseTo(2)))
                .all().get();
            waitForPartitionCount(admin, left, 2);
            waitForPartitionCount(admin, right, 2);
            application.waitForTasks(Set.of("0_0", "0_1"), "removed");
            produceOne(producer, right, 1, "k1", "right-removed");
            produceOne(producer, left, 1, "k1", "left-removed");
            results.waitForValues(List.of("left-removed+right-removed"), application, "removed");
            application.assertUndisturbed("removing the same partitions of both join inputs");
        }
    }
}
