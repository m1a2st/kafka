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
import org.apache.kafka.clients.admin.PartitionsToDelete;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.internals.BuiltInPartitioner;
import org.apache.kafka.common.PartitionDrainState;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.integration.PartitionDeletionTestSupport.Application;
import org.apache.kafka.streams.integration.PartitionDeletionTestSupport.HighestPartitioner;
import org.apache.kafka.streams.integration.PartitionDeletionTestSupport.Output;
import org.apache.kafka.streams.integration.utils.EmbeddedKafkaCluster;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.CLASSIC;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.NEVER_MS;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.assertHolds;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.createTopic;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.decreaseTo;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.drainStates;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.increaseTo;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.produceKeyed;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.producer;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.streamsConfig;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.waitForActive;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.waitForDrainState;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.waitForDrainStates;
import static org.apache.kafka.streams.integration.PartitionDeletionTestSupport.waitForPartitionCount;
import static org.apache.kafka.streams.utils.TestUtils.safeUniqueTestName;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Kafka Streams applications that write to a topic while partitions of it are deleted.
 * <p>
 * An application is not told about a drain. Its producer learns of it from metadata and then routes new records
 * to the active partitions only. Until the writes of a draining partition are fenced it accepts what is still sent
 * to it; afterwards such a record fails, and the application processes it again and routes it anew.
 */
@Tag("integration")
@Timeout(600)
public class PartitionDeletionSinkIntegrationTest {
    private static final EmbeddedKafkaCluster CLUSTER = new EmbeddedKafkaCluster(1, PartitionDeletionTestSupport.brokerConfig());

    @BeforeAll
    public static void startCluster() {
        CLUSTER.start();
    }

    @AfterAll
    public static void closeCluster() {
        CLUSTER.stop();
    }

    private static boolean committedOnly(final String guarantee) {
        return guarantee.equals(StreamsConfig.EXACTLY_ONCE_V2);
    }

    /**
     * An application whose producer does not refresh its metadata by itself, so that it learns of a drain only
     * from a failed write, and whose writes fail after a few seconds.
     */
    private static Properties unawareProducerConfig(final String applicationId, final String guarantee) {
        final Properties config = unawareProducerConfigWithDefaultTimeouts(applicationId, guarantee);
        config.put(StreamsConfig.producerPrefix(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG), 6000);
        config.put(StreamsConfig.producerPrefix(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG), 3000);
        return config;
    }

    /**
     * An application whose producer does not refresh its metadata by itself and keeps the timeouts that Kafka
     * Streams gives it. With exactly-once processing a write then has no delivery timeout of its own.
     */
    private static Properties unawareProducerConfigWithDefaultTimeouts(final String applicationId, final String guarantee) {
        final Properties config = streamsConfig(CLUSTER, applicationId, CLASSIC, guarantee);
        config.put(StreamsConfig.producerPrefix(ProducerConfig.METADATA_MAX_AGE_CONFIG), (int) NEVER_MS);
        return config;
    }

    private static StreamsBuilder copyingToHighestPartition(final String input, final String sink) {
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream(input, Consumed.with(Serdes.String(), Serdes.String()))
            .to(sink, Produced.with(Serdes.String(), Serdes.String()).withStreamPartitioner(new HighestPartitioner()));
        return builder;
    }

    @ParameterizedTest
    @CsvSource({"classic,at_least_once", "classic,exactly_once_v2", "streams,at_least_once", "streams,exactly_once_v2"})
    public void sinkPartitionersFollowDrainAndReopening(final String groupProtocol, final String guarantee, final TestInfo testInfo)
        throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String byKey = "by-key-" + name;
        final String byCustom = "by-custom-" + name;
        createTopic(CLUSTER, input, 1);
        createTopic(CLUSTER, byKey, 4, NEVER_MS, NEVER_MS);
        createTopic(CLUSTER, byCustom, 4, NEVER_MS, NEVER_MS);
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> stream = builder.stream(input, Consumed.with(Serdes.String(), Serdes.String()));
        stream.to(byKey, Produced.with(Serdes.String(), Serdes.String()));
        stream.to(byCustom, Produced.with(Serdes.String(), Serdes.String()).withStreamPartitioner(new HighestPartitioner()));

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> keyed = new Output<>(CLUSTER, byKey, StringDeserializer.class, committedOnly(guarantee));
             final Output<String> custom = new Output<>(CLUSTER, byCustom, StringDeserializer.class, committedOnly(guarantee));
             final Application application = new Application(builder, streamsConfig(CLUSTER, "app-" + name, groupProtocol, guarantee))) {
            final List<String> all = new ArrayList<>();
            final List<String> active = produceKeyed(producer, input, "active", 32);
            keyed.waitForValues(active, application, "active");
            custom.waitForValues(active, application, "active");
            verifySinkRouting(keyed, custom, active, 4);
            all.addAll(active);

            // Both sink topics lose their upper half. The application is not restarted and is not told: its
            // producer finds out with its next metadata refresh. What it writes until then still goes to the
            // draining partitions, which accept it during the write grace period.
            admin.deletePartitions(Map.of(byKey, PartitionsToDelete.decreaseTo(2), byCustom, PartitionsToDelete.decreaseTo(2)))
                .all().get(30, TimeUnit.SECONDS);
            waitForDrainState(admin, byKey, 3, PartitionDrainState.WRITE_GRACE);
            waitForDrainState(admin, byCustom, 3, PartitionDrainState.WRITE_GRACE);
            all.addAll(waitForRoutingTo(1, "draining-probe", producer, input, custom, application));
            final List<String> draining = produceKeyed(producer, input, "draining", 32);
            keyed.waitForValues(draining, application, "draining");
            custom.waitForValues(draining, application, "draining");
            verifySinkRouting(keyed, custom, draining, 2);
            all.addAll(draining);

            // The drains are cancelled and the partitioners are shown all four partitions again.
            admin.createPartitions(Map.of(byKey, NewPartitions.increaseTo(4), byCustom, NewPartitions.increaseTo(4)))
                .all().get(30, TimeUnit.SECONDS);
            waitForActive(admin, byKey, 4);
            waitForActive(admin, byCustom, 4);
            all.addAll(waitForRoutingTo(3, "reopened-probe", producer, input, custom, application));
            final List<String> reopened = produceKeyed(producer, input, "reopened", 32);
            keyed.waitForValues(reopened, application, "reopened");
            custom.waitForValues(reopened, application, "reopened");
            verifySinkRouting(keyed, custom, reopened, 4);
            all.addAll(reopened);

            // No write failed at any point, so nothing was processed twice.
            keyed.waitForValues(all, application, "reopened");
            keyed.assertExactlyOnce(all, "draining and reopening the sink topics");
            custom.assertExactlyOnce(all, "draining and reopening the sink topics");
            application.assertUndisturbed("draining and reopening the sink topics");
        }
    }

    /**
     * Send records through the application until its custom partitioner routes one to the expected partition,
     * which shows that its producer has seen the change of the topic. Returns every record that was sent; each
     * of them arrived on the partition that the producer knew as the highest one at the time.
     */
    private static List<String> waitForRoutingTo(final int expectedPartition, final String phase,
                                                 final KafkaProducer<String, String> producer, final String input,
                                                 final Output<String> custom, final Application application) throws Exception {
        final List<String> probes = new ArrayList<>();
        TestUtils.waitForCondition(() -> {
            final List<String> probe = produceKeyed(producer, input, phase + "-" + probes.size(), 1);
            probes.addAll(probe);
            custom.waitForValues(probe, application, phase);
            return custom.partitionsByValue.get(probe.get(0)).equals(Set.of(expectedPartition));
        }, 60000, 200, () -> "The custom partitioner was never shown the partition count that makes it choose " + expectedPartition);
        for (final String probe : probes) {
            final Set<Integer> partitions = custom.partitionsByValue.get(probe);
            assertTrue(partitions.equals(Set.of(1)) || partitions.equals(Set.of(3)), "Partitions of " + probe + ": " + partitions);
        }
        return probes;
    }

    /**
     * Every record went where its partitioner sends it given the number of partitions that producers may write
     * to, and nowhere else.
     */
    private static void verifySinkRouting(final Output<String> keyed, final Output<String> custom, final List<String> values,
                                          final int activeCount) {
        for (final String value : values) {
            final int byKey = BuiltInPartitioner.partitionForKey(value.getBytes(StandardCharsets.UTF_8), activeCount);
            assertEquals(Set.of(byKey), keyed.partitionsByValue.get(value), "Partition of " + value + " by key with " + activeCount);
            assertEquals(Set.of(activeCount - 1), custom.partitionsByValue.get(value),
                "Partition of " + value + " by the custom partitioner with " + activeCount);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"at_least_once", "exactly_once_v2"})
    public void writesToDrainingSinkPartitionSucceedDuringTheWriteGracePeriod(final String guarantee, final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String sink = "sink-" + name;
        createTopic(CLUSTER, input, 1);
        createTopic(CLUSTER, sink, 4, NEVER_MS, NEVER_MS);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> results = new Output<>(CLUSTER, sink, StringDeserializer.class, committedOnly(guarantee));
             final Application application = new Application(copyingToHighestPartition(input, sink),
                 unawareProducerConfig("app-" + name, guarantee))) {
            final List<String> values = new ArrayList<>(produceKeyed(producer, input, "active", 5));
            results.waitForValues(values, application, "active");

            // The producer of the application has not refreshed its metadata and keeps writing to the highest
            // partition. Its writes, and with exactly-once its transactions, complete as before.
            decreaseTo(admin, sink, 2);
            waitForDrainState(admin, sink, 3, PartitionDrainState.WRITE_GRACE);
            values.addAll(produceKeyed(producer, input, "draining", 5));
            results.waitForValues(values, application, "draining");

            increaseTo(admin, sink, 4);
            waitForActive(admin, sink, 4);
            values.addAll(produceKeyed(producer, input, "reopened", 5));
            results.waitForValues(values, application, "reopened");
            for (final String value : values) {
                assertEquals(Set.of(3), results.partitionsByValue.get(value), "Partitions of " + value);
            }
            results.assertExactlyOnce(values, "writing to a draining partition during its write grace period");
            application.assertUndisturbed("writing to a draining partition during its write grace period");
        }
    }

    @Test
    public void recordsRoutedToFencedSinkPartitionAreProcessedAgainAndRoutedToActivePartition(final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        verifyRecordsRoutedToFencedSinkPartition(name, StreamsConfig.AT_LEAST_ONCE,
            unawareProducerConfig("app-" + name, StreamsConfig.AT_LEAST_ONCE));
    }

    /**
     * With exactly-once processing Kafka Streams gives a write no delivery timeout of its own, so the rejected
     * write is retried until the transaction times out. The producer then finds that its transaction was aborted,
     * and the thread closes its tasks, rejoins the group and processes the records again.
     */
    @Test
    public void recordsRoutedToFencedSinkPartitionAreProcessedAgainWithExactlyOnce(final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        verifyRecordsRoutedToFencedSinkPartition(name, StreamsConfig.EXACTLY_ONCE_V2,
            unawareProducerConfigWithDefaultTimeouts("app-" + name, StreamsConfig.EXACTLY_ONCE_V2));
    }

    @Disabled("TaskManager.handleCorruption commits the transaction of a producer that is in an abortable error state " +
        "after a transactional batch expired, and the StreamsException of that commit kills the stream thread")
    @Test
    public void recordsRoutedToFencedSinkPartitionAreProcessedAgainWithExactlyOnceAndDeliveryTimeout(final TestInfo testInfo)
        throws Exception {
        final String name = safeUniqueTestName(testInfo);
        verifyRecordsRoutedToFencedSinkPartition(name, StreamsConfig.EXACTLY_ONCE_V2,
            unawareProducerConfig("app-" + name, StreamsConfig.EXACTLY_ONCE_V2));
    }

    private static void verifyRecordsRoutedToFencedSinkPartition(final String name, final String guarantee, final Properties config)
        throws Exception {
        final String input = "input-" + name;
        final String sink = "sink-" + name;
        createTopic(CLUSTER, input, 1);
        createTopic(CLUSTER, sink, 4, 0L, NEVER_MS);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> results = new Output<>(CLUSTER, sink, StringDeserializer.class, committedOnly(guarantee));
             final Application application = new Application(copyingToHighestPartition(input, sink), config)) {
            final List<String> active = produceKeyed(producer, input, "active", 5);
            results.waitForValues(active, application, "active");

            // Without a write grace period the writes are fenced at once. The leader confirms the drain only with
            // the fence in place, so from then on it rejects what the application still sends to the partition.
            decreaseTo(admin, sink, 2);
            waitForDrainState(admin, sink, 3, PartitionDrainState.CONFIRMED);
            final List<String> fenced = produceKeyed(producer, input, "fenced", 5);
            // The rejected records are not routed anew by the producer. Their write fails, the application
            // processes them again, and its partitioner is then shown the two active partitions.
            results.waitForValues(fenced, application, "fenced");
            for (final String value : active) {
                assertEquals(Set.of(3), results.partitionsByValue.get(value), "Partitions of " + value);
            }
            for (final String value : fenced) {
                assertEquals(Set.of(1), results.partitionsByValue.get(value), "Partitions of " + value);
            }
            if (committedOnly(guarantee)) {
                results.assertExactlyOnce(fenced, "writing to a fenced partition");
            }
            results.assertExactlyOnce(active, "writing to a fenced partition");
            application.waitForRunning("fenced");
            application.assertUndisturbed("writing to a fenced partition");

            final List<String> afterwards = produceKeyed(producer, input, "afterwards", 5);
            results.waitForValues(afterwards, application, "afterwards");
            for (final String value : afterwards) {
                assertEquals(Set.of(1), results.partitionsByValue.get(value), "Partitions of " + value);
            }
            results.assertExactlyOnce(afterwards, "writing after the fence");
        }
    }

    /**
     * Forwards every record and then, for a record whose value starts with "hold", waits to be released, which
     * keeps the transaction of the application open.
     */
    private static final class HoldingProcessor implements Processor<String, String, String, String> {
        private final CountDownLatch release;
        private ProcessorContext<String, String> context;

        HoldingProcessor(final CountDownLatch release) {
            this.release = release;
        }

        @Override
        public void init(final ProcessorContext<String, String> context) {
            this.context = context;
        }

        @Override
        public void process(final Record<String, String> record) {
            context.forward(record);
            if (record.value().startsWith("hold")) {
                try {
                    release.await(120, TimeUnit.SECONDS);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    @Test
    public void openTransactionOfTheApplicationHoldsBackTheRemovalOfItsSinkPartition(final TestInfo testInfo) throws Exception {
        final String name = safeUniqueTestName(testInfo);
        final String input = "input-" + name;
        final String sink = "sink-" + name;
        createTopic(CLUSTER, input, 1);
        createTopic(CLUSTER, sink, 4);
        final CountDownLatch release = new CountDownLatch(1);
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream(input, Consumed.with(Serdes.String(), Serdes.String()))
            .process(() -> new HoldingProcessor(release))
            .to(sink, Produced.with(Serdes.String(), Serdes.String()).withStreamPartitioner(new HighestPartitioner()));
        final Properties config = streamsConfig(CLUSTER, "app-" + name, CLASSIC, StreamsConfig.EXACTLY_ONCE_V2);
        // The transaction must outlive the time for which the test holds it open.
        config.put(StreamsConfig.producerPrefix(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG), 120000);

        try (final Admin admin = CLUSTER.createAdminClient();
             final KafkaProducer<String, String> producer = producer(CLUSTER);
             final Output<String> uncommitted = new Output<>(CLUSTER, sink, StringDeserializer.class, false);
             final Output<String> committed = new Output<>(CLUSTER, sink, StringDeserializer.class, true);
             final Application application = new Application(builder, config)) {
            try {
                final List<String> first = produceKeyed(producer, input, "first", 1);
                committed.waitForValues(first, application, "active");

                // The application writes a record to the highest partition and does not commit its transaction.
                final List<String> held = produceKeyed(producer, input, "hold", 1);
                uncommitted.waitForValues(held, application, "holding the transaction open");
                assertEquals(Set.of(3), uncommitted.partitionsByValue.get(held.get(0)));

                // The topic has neither a write grace period nor a drain interval, so nothing but the open
                // transaction stands between the request and the removal. Partition 2 has no transaction and is
                // confirmed, but it is removed only after partition 3.
                decreaseTo(admin, sink, 2);
                waitForDrainStates(admin, sink, PartitionDrainState.NOT_DRAINING, PartitionDrainState.NOT_DRAINING,
                    PartitionDrainState.CONFIRMED, PartitionDrainState.WRITES_FENCED);
                assertHolds(6000, () -> drainStates(admin, sink).equals(List.of(PartitionDrainState.NOT_DRAINING,
                        PartitionDrainState.NOT_DRAINING, PartitionDrainState.CONFIRMED, PartitionDrainState.WRITES_FENCED)),
                    "The partitions must stay as they are for as long as the transaction is open");
                committed.poll();
                assertFalse(committed.partitionsByValue.containsKey(held.get(0)), "The transaction must still be open");
            } finally {
                release.countDown();
            }

            // The application commits. The commit marker passes the write fence, the record becomes readable in
            // the draining partition, and only then are the partitions removed.
            final List<String> held = List.of("hold-0");
            committed.waitForValues(held, application, "committing the transaction");
            assertEquals(Set.of(3), committed.partitionsByValue.get("hold-0"));
            waitForPartitionCount(admin, sink, 2);

            final List<String> afterwards = produceKeyed(producer, input, "afterwards", 3);
            committed.waitForValues(afterwards, application, "removed");
            for (final String value : afterwards) {
                assertEquals(Set.of(1), committed.partitionsByValue.get(value), "Partitions of " + value);
            }
            final List<String> all = new ArrayList<>(List.of("first-0", "hold-0"));
            all.addAll(afterwards);
            committed.assertExactlyOnce(all, "committing a transaction on a fenced partition");
            application.assertUndisturbed("committing a transaction on a fenced partition");
        }
    }
}
