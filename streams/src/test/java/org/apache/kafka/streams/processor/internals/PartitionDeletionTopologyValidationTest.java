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
package org.apache.kafka.streams.processor.internals;

import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionDrainState;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyWrapper;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.errors.TopologyException;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.kstream.StreamJoined;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.internals.InternalTopologyBuilder.TopicsInfo;
import org.apache.kafka.streams.processor.internals.TopologyMetadata.Subtopology;
import org.apache.kafka.streams.processor.internals.assignment.CopartitionedTopicsEnforcer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a rebalance of the classic protocol derives from a topology after topics have lost partitions: the tasks,
 * and whether the internal topics of the application still fit.
 * <p>
 * The steps are the ones that {@link StreamsPartitionAssignor} runs, with the real {@link RepartitionTopics},
 * {@link CopartitionedTopicsEnforcer}, {@link PartitionGrouper}, {@link ChangelogTopics} and
 * {@link InternalTopicManager} over a {@link MockAdminClient} that holds the internal topics. A topic that has lost
 * partitions is replaced in the admin client by one with fewer partitions.
 */
public class PartitionDeletionTopologyValidationTest {
    private static final String APPLICATION_ID = "shrink-app";
    private static final String LOG_PREFIX = "[shrink-test] ";
    private static final Node BROKER = new Node(0, "localhost", 9092);
    private static final List<Node> BROKERS = Collections.singletonList(BROKER);
    private static final String COUNTS_CHANGELOG = APPLICATION_ID + "-counts-changelog";
    private static final String COUNTS_REPARTITION = APPLICATION_ID + "-counts-repartition";

    private final MockAdminClient admin = new MockAdminClient(BROKERS, BROKER);
    private final StreamsConfig config = new StreamsConfig(streamsProperties());
    private final InternalTopicManager internalTopicManager = new InternalTopicManager(new MockTime(), admin, config);

    private static Properties streamsProperties() {
        final Properties properties = new Properties();
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        properties.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        properties.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        return properties;
    }

    @AfterEach
    public void closeAdmin() {
        admin.close();
    }

    // ---------------------------------------------------------------------------------------------------------
    // Topologies
    // ---------------------------------------------------------------------------------------------------------

    private static Topology stateless() {
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream("input", Consumed.with(Serdes.String(), Serdes.String())).mapValues(value -> value).to("output");
        return builder.build();
    }

    private static Topology merged() {
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream("first", Consumed.with(Serdes.String(), Serdes.String()))
            .merge(builder.stream("second", Consumed.with(Serdes.String(), Serdes.String())))
            .to("output");
        return builder.build();
    }

    /**
     * Subtopology 0 reads the input, subtopology 1 counts.
     */
    private static Topology countingByNewKey() {
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream("input", Consumed.with(Serdes.String(), Serdes.String()))
            .selectKey((key, value) -> value)
            .groupByKey()
            .count(Materialized.as("counts"));
        return builder.build();
    }

    private static Topology countingByNewKeyWithConfiguredPartitions(final int partitions) {
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream("input", Consumed.with(Serdes.String(), Serdes.String()))
            .selectKey((key, value) -> value)
            .repartition(Repartitioned.<String, String>as("configured").withNumberOfPartitions(partitions))
            .groupByKey()
            .count(Materialized.as("counts"));
        return builder.build();
    }

    private static Topology counting() {
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream("input", Consumed.with(Serdes.String(), Serdes.String()))
            .groupByKey()
            .count(Materialized.as("counts"));
        return builder.build();
    }

    private static Topology joining() {
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> left = builder.stream("left", Consumed.with(Serdes.String(), Serdes.String()));
        final KStream<String, String> right = builder.stream("right", Consumed.with(Serdes.String(), Serdes.String()));
        left.join(right, (leftValue, rightValue) -> leftValue + rightValue, JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(1)),
            StreamJoined.<String, String, String>as("join").withKeySerde(Serdes.String()).withValueSerde(Serdes.String())
                .withOtherValueSerde(Serdes.String()))
            .to("output");
        return builder.build();
    }

    /**
     * The left side of the join passes through a repartition topic, the right side is read as it is.
     */
    private static Topology joiningARepartitionedStream() {
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> left = builder.stream("left", Consumed.with(Serdes.String(), Serdes.String()))
            .selectKey((key, value) -> value);
        final KStream<String, String> right = builder.stream("right", Consumed.with(Serdes.String(), Serdes.String()));
        left.join(right, (leftValue, rightValue) -> leftValue + rightValue, JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(1)),
            StreamJoined.<String, String, String>as("join").withKeySerde(Serdes.String()).withValueSerde(Serdes.String())
                .withOtherValueSerde(Serdes.String()))
            .to("output");
        return builder.build();
    }

    /**
     * A join of two topics that are read as they are, next to an unrelated aggregation that needs a repartition
     * topic.
     */
    private static Topology joiningNextToARepartitionedAggregation() {
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> left = builder.stream("left", Consumed.with(Serdes.String(), Serdes.String()));
        final KStream<String, String> right = builder.stream("right", Consumed.with(Serdes.String(), Serdes.String()));
        left.join(right, (leftValue, rightValue) -> leftValue + rightValue, JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(1)),
            StreamJoined.<String, String, String>as("join").withKeySerde(Serdes.String()).withValueSerde(Serdes.String())
                .withOtherValueSerde(Serdes.String()))
            .to("output");
        builder.stream("input", Consumed.with(Serdes.String(), Serdes.String()))
            .selectKey((key, value) -> value)
            .groupByKey()
            .count(Materialized.as("counts"));
        return builder.build();
    }

    // ---------------------------------------------------------------------------------------------------------
    // A rebalance
    // ---------------------------------------------------------------------------------------------------------

    /**
     * What the assignor derives from the topology and the topics before it distributes the tasks.
     */
    private static final class Rebalance {
        final Map<TaskId, Set<TopicPartition>> partitionsForTask;
        final ChangelogTopics changelogTopics;

        Rebalance(final Map<TaskId, Set<TopicPartition>> partitionsForTask, final ChangelogTopics changelogTopics) {
            this.partitionsForTask = partitionsForTask;
            this.changelogTopics = changelogTopics;
        }

        Set<String> tasks() {
            return partitionsForTask.keySet().stream().map(TaskId::toString).collect(Collectors.toCollection(TreeSet::new));
        }

        Set<String> statefulTasks() {
            return changelogTopics.statefulTaskIds().stream().map(TaskId::toString).collect(Collectors.toCollection(TreeSet::new));
        }
    }

    private TopologyMetadata application(final Topology topology) {
        final TopologyMetadata topologyMetadata = new TopologyMetadata(TopologyWrapper.getInternalTopologyBuilder(topology), config);
        topologyMetadata.buildAndRewriteTopology();
        return topologyMetadata;
    }

    /**
     * Run the steps of an assignment that depend on the partitions of the topics.
     *
     * @param partitionCounts the partitions that the consumer of the group leader sees for each topic that the
     *                        application does not manage, draining partitions included
     */
    private Rebalance rebalance(final TopologyMetadata application, final Map<String, Integer> partitionCounts) {
        final Cluster metadata = cluster(partitionCounts);
        final RepartitionTopics repartitionTopics = new RepartitionTopics(application, internalTopicManager,
            new CopartitionedTopicsEnforcer(LOG_PREFIX), metadata, LOG_PREFIX);
        repartitionTopics.setup();
        final Cluster fullMetadata = metadata.withPartitions(repartitionTopics.topicPartitionsInfo());

        final Map<Subtopology, TopicsInfo> topicGroups = application.subtopologyTopicsInfoMapExcluding(Collections.emptySet());
        final Map<Subtopology, Set<String>> sourceTopicsByGroup = new HashMap<>();
        for (final Map.Entry<Subtopology, TopicsInfo> entry : topicGroups.entrySet()) {
            sourceTopicsByGroup.put(entry.getKey(), entry.getValue().sourceTopics);
        }
        final Map<TaskId, Set<TopicPartition>> partitionsForTask = new PartitionGrouper().partitionGroups(sourceTopicsByGroup, fullMetadata);

        final Map<Subtopology, Set<TaskId>> tasksForTopicGroup = new HashMap<>();
        for (final TaskId task : partitionsForTask.keySet()) {
            tasksForTopicGroup.computeIfAbsent(new Subtopology(task.subtopology(), task.topologyName()), subtopology -> new HashSet<>()).add(task);
        }
        final ChangelogTopics changelogTopics = new ChangelogTopics(internalTopicManager, topicGroups, tasksForTopicGroup, LOG_PREFIX);
        changelogTopics.setup();
        return new Rebalance(partitionsForTask, changelogTopics);
    }

    private static Cluster cluster(final Map<String, Integer> partitionCounts) {
        final List<PartitionInfo> partitions = new ArrayList<>();
        for (final Map.Entry<String, Integer> entry : partitionCounts.entrySet()) {
            for (int partition = 0; partition < entry.getValue(); partition++) {
                partitions.add(new PartitionInfo(entry.getKey(), partition, BROKER, new Node[] {BROKER}, new Node[] {BROKER}));
            }
        }
        return new Cluster("cluster", BROKERS, partitions, Collections.emptySet(), Collections.emptySet());
    }

    private static Map<String, Integer> counts(final String topic, final int partitions) {
        return Collections.singletonMap(topic, partitions);
    }

    private static Map<String, Integer> counts(final String first, final int firstPartitions,
                                               final String second, final int secondPartitions) {
        final Map<String, Integer> counts = new HashMap<>();
        counts.put(first, firstPartitions);
        counts.put(second, secondPartitions);
        return counts;
    }

    private int partitionCount(final String topic) throws Exception {
        return admin.describeTopics(Collections.singletonList(topic)).allTopicNames().get().get(topic).partitions().size();
    }

    /**
     * Replace an internal topic with one that has the given partitions and the same configuration, as if an
     * operator had deleted partitions of it and the cluster had removed them.
     */
    private void replaceTopic(final String topic, final List<TopicPartitionInfo> partitions, final Map<String, String> configs)
        throws Exception {
        admin.deleteTopics(Collections.singletonList(topic)).all().get();
        admin.addTopic(false, topic, partitions, configs);
    }

    private static List<TopicPartitionInfo> activePartitions(final int count) {
        return IntStream.range(0, count)
            .mapToObj(partition -> new TopicPartitionInfo(partition, BROKER, BROKERS, BROKERS))
            .collect(Collectors.toList());
    }

    /**
     * @param firstDraining the partitions from this ID on are draining in the given state
     */
    private static List<TopicPartitionInfo> partitionsWithDrainingTail(final int count, final int firstDraining,
                                                                       final PartitionDrainState state) {
        return IntStream.range(0, count)
            .mapToObj(partition -> partition < firstDraining ?
                new TopicPartitionInfo(partition, BROKER, BROKERS, BROKERS) :
                new TopicPartitionInfo(partition, BROKER, BROKERS, BROKERS, Collections.emptyList(), Collections.emptyList(),
                    state, 1000L, 2000L))
            .collect(Collectors.toList());
    }

    private static Set<TopicPartition> partitions(final String topic, final int... ids) {
        final Set<TopicPartition> partitions = new HashSet<>();
        for (final int id : ids) {
            partitions.add(new TopicPartition(topic, id));
        }
        return partitions;
    }

    private static Set<String> tasks(final String... tasks) {
        return new TreeSet<>(Set.of(tasks));
    }

    // ---------------------------------------------------------------------------------------------------------
    // Tasks
    // ---------------------------------------------------------------------------------------------------------

    @Test
    public void tasksAreDerivedFromTheRemainingSourcePartitions() {
        final TopologyMetadata application = application(stateless());

        assertEquals(tasks("0_0", "0_1", "0_2", "0_3"), rebalance(application, counts("input", 4)).tasks());

        final Rebalance shrunk = rebalance(application, counts("input", 2));
        assertEquals(tasks("0_0", "0_1"), shrunk.tasks());
        assertEquals(partitions("input", 0), shrunk.partitionsForTask.get(new TaskId(0, 0)));
        assertEquals(partitions("input", 1), shrunk.partitionsForTask.get(new TaskId(0, 1)));
        assertEquals(Collections.emptySet(), shrunk.statefulTasks());
    }

    @Test
    public void tasksReturnWhenTheSourceGrowsBack() {
        final TopologyMetadata application = application(stateless());
        rebalance(application, counts("input", 3));
        rebalance(application, counts("input", 1));

        final Rebalance grown = rebalance(application, counts("input", 3));

        assertEquals(tasks("0_0", "0_1", "0_2"), grown.tasks());
        assertEquals(partitions("input", 2), grown.partitionsForTask.get(new TaskId(0, 2)));
    }

    @Test
    public void sourceShrunkToOnePartitionLeavesOneTask() {
        final TopologyMetadata application = application(stateless());
        rebalance(application, counts("input", 5));

        assertEquals(tasks("0_0"), rebalance(application, counts("input", 1)).tasks());
    }

    @Test
    public void tasksOfMergedSourcesFollowTheLargestRemainingPartitionCount() {
        final TopologyMetadata application = application(merged());
        assertEquals(tasks("0_0", "0_1", "0_2"), rebalance(application, counts("first", 3, "second", 3)).tasks());

        // Only one of the two topics shrinks: every task stays, and the upper ones read the other topic only.
        final Rebalance oneShrunk = rebalance(application, counts("first", 1, "second", 3));
        assertEquals(tasks("0_0", "0_1", "0_2"), oneShrunk.tasks());
        final Set<TopicPartition> firstTask = partitions("first", 0);
        firstTask.add(new TopicPartition("second", 0));
        assertEquals(firstTask, oneShrunk.partitionsForTask.get(new TaskId(0, 0)));
        assertEquals(partitions("second", 1), oneShrunk.partitionsForTask.get(new TaskId(0, 1)));
        assertEquals(partitions("second", 2), oneShrunk.partitionsForTask.get(new TaskId(0, 2)));

        // Both shrink: the tasks above the larger of the two counts go.
        assertEquals(tasks("0_0", "0_1"), rebalance(application, counts("first", 1, "second", 2)).tasks());
    }

    // ---------------------------------------------------------------------------------------------------------
    // Repartition topics
    // ---------------------------------------------------------------------------------------------------------

    @Test
    public void repartitionTopicNoLongerFitsAfterItsSourceShrinks() throws Exception {
        final TopologyMetadata application = application(countingByNewKey());
        assertEquals(tasks("0_0", "0_1", "0_2", "1_0", "1_1", "1_2"), rebalance(application, counts("input", 3)).tasks());
        assertEquals(3, partitionCount(COUNTS_REPARTITION));

        // The repartition topic takes the partition count of its source and must have exactly that many.
        final StreamsException exception = assertThrows(StreamsException.class, () -> rebalance(application, counts("input", 2)));

        assertTrue(exception.getMessage().contains(COUNTS_REPARTITION), exception.getMessage());
        assertTrue(exception.getMessage().contains("expected: 2; actual: 3"), exception.getMessage());
        assertEquals(3, partitionCount(COUNTS_REPARTITION), "The application must not change the topic itself");
    }

    @Test
    public void restartedApplicationRejectsRepartitionTopicOfShrunkSource() {
        rebalance(application(countingByNewKey()), counts("input", 3));

        final TopologyMetadata restarted = application(countingByNewKey());
        final StreamsException exception = assertThrows(StreamsException.class, () -> rebalance(restarted, counts("input", 2)));

        assertTrue(exception.getMessage().contains(COUNTS_REPARTITION), exception.getMessage());
        assertTrue(exception.getMessage().contains("StreamsResetter"), "The message must name the remedy: " + exception.getMessage());
    }

    @Test
    public void repartitionTopicFitsAgainAfterItsSourceGrowsBack() {
        final TopologyMetadata application = application(countingByNewKey());
        rebalance(application, counts("input", 3));
        assertThrows(StreamsException.class, () -> rebalance(application, counts("input", 2)));

        final Rebalance grown = rebalance(application, counts("input", 3));

        assertEquals(tasks("0_0", "0_1", "0_2", "1_0", "1_1", "1_2"), grown.tasks());
        assertEquals(tasks("1_0", "1_1", "1_2"), grown.statefulTasks());
    }

    @Test
    public void repartitionTopicWithConfiguredPartitionCountIsIndependentOfItsSource() throws Exception {
        final TopologyMetadata application = application(countingByNewKeyWithConfiguredPartitions(3));
        assertEquals(tasks("0_0", "0_1", "0_2", "0_3", "1_0", "1_1", "1_2"), rebalance(application, counts("input", 4)).tasks());

        // The source shrinks below the configured count: only the tasks that read the source go.
        final Rebalance shrunk = rebalance(application, counts("input", 2));

        assertEquals(tasks("0_0", "0_1", "1_0", "1_1", "1_2"), shrunk.tasks());
        assertEquals(tasks("1_0", "1_1", "1_2"), shrunk.statefulTasks());
        assertEquals(3, partitionCount(APPLICATION_ID + "-configured-repartition"));
        assertEquals(3, partitionCount(COUNTS_CHANGELOG));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    public void repartitionTopicThatLostPartitionsIsRejected(final int remaining) throws Exception {
        final TopologyMetadata application = application(countingByNewKey());
        rebalance(application, counts("input", 3));
        replaceTopic(COUNTS_REPARTITION, activePartitions(remaining), repartitionConfigs());

        final StreamsException exception = assertThrows(StreamsException.class, () -> rebalance(application, counts("input", 3)));

        assertTrue(exception.getMessage().contains(COUNTS_REPARTITION), exception.getMessage());
        assertTrue(exception.getMessage().contains("expected: 3; actual: " + remaining), exception.getMessage());
    }

    @ParameterizedTest
    @EnumSource(value = PartitionDrainState.class, names = "NOT_DRAINING", mode = EnumSource.Mode.EXCLUDE)
    public void repartitionTopicWithDrainingPartitionsStillFits(final PartitionDrainState state) throws Exception {
        final TopologyMetadata application = application(countingByNewKey());
        rebalance(application, counts("input", 3));
        // A draining partition is still there, so the topic has the count that the application expects until
        // the partition is removed.
        replaceTopic(COUNTS_REPARTITION, partitionsWithDrainingTail(3, 1, state), repartitionConfigs());

        final Rebalance draining = rebalance(application, counts("input", 3));

        assertEquals(tasks("0_0", "0_1", "0_2", "1_0", "1_1", "1_2"), draining.tasks());
        assertEquals(partitions(COUNTS_REPARTITION, 2), draining.partitionsForTask.get(new TaskId(1, 2)));
    }

    private static Map<String, String> repartitionConfigs() {
        final Map<String, String> configs = new HashMap<>();
        configs.put(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE);
        configs.put(TopicConfig.RETENTION_MS_CONFIG, "-1");
        return configs;
    }

    // ---------------------------------------------------------------------------------------------------------
    // Changelog topics
    // ---------------------------------------------------------------------------------------------------------

    @Test
    public void changelogKeepsThePartitionsOfTasksThatAreGone() throws Exception {
        final TopologyMetadata application = application(counting());
        final Rebalance initial = rebalance(application, counts("input", 4));
        assertEquals(tasks("0_0", "0_1", "0_2", "0_3"), initial.statefulTasks());
        assertEquals(4, partitionCount(COUNTS_CHANGELOG));

        final Rebalance shrunk = rebalance(application, counts("input", 2));

        assertEquals(tasks("0_0", "0_1"), shrunk.tasks());
        assertEquals(tasks("0_0", "0_1"), shrunk.statefulTasks());
        assertEquals(partitions(COUNTS_CHANGELOG, 0, 1), shrunk.changelogTopics.preExistingNonSourceTopicBasedPartitions());
        assertEquals(partitions(COUNTS_CHANGELOG, 1), shrunk.changelogTopics.preExistingPartitionsFor(new TaskId(0, 1)));
        assertEquals(Collections.emptySet(), shrunk.changelogTopics.preExistingPartitionsFor(new TaskId(0, 2)));
        assertEquals(Collections.emptySet(), shrunk.changelogTopics.preExistingPartitionsFor(new TaskId(0, 3)));
        assertEquals(4, partitionCount(COUNTS_CHANGELOG), "The application must not change the topic itself");
    }

    @Test
    public void restartedApplicationAcceptsChangelogWithSurplusPartitions() {
        rebalance(application(counting()), counts("input", 4));

        final Rebalance restarted = rebalance(application(counting()), counts("input", 1));

        assertEquals(tasks("0_0"), restarted.statefulTasks());
        assertEquals(partitions(COUNTS_CHANGELOG, 0), restarted.changelogTopics.preExistingNonSourceTopicBasedPartitions());
    }

    @Test
    public void recreatedTaskFindsTheChangelogPartitionOfTheRemovedTask() {
        final TopologyMetadata application = application(counting());
        rebalance(application, counts("input", 3));
        rebalance(application, counts("input", 2));

        final Rebalance grown = rebalance(application, counts("input", 3));

        // The changelog kept the partition, so the task that comes back is not treated as a new one: the
        // assignor looks up the end offset of its changelog partition, and the task restores what is in it.
        assertEquals(tasks("0_0", "0_1", "0_2"), grown.statefulTasks());
        assertEquals(partitions(COUNTS_CHANGELOG, 2), grown.changelogTopics.preExistingPartitionsFor(new TaskId(0, 2)));
        assertEquals(partitions(COUNTS_CHANGELOG, 0, 1, 2), grown.changelogTopics.preExistingNonSourceTopicBasedPartitions());
    }

    @Test
    public void surplusChangelogPartitionsCanBeDeletedAfterTheSourceShrank() throws Exception {
        final TopologyMetadata application = application(counting());
        rebalance(application, counts("input", 4));
        rebalance(application, counts("input", 2));
        replaceTopic(COUNTS_CHANGELOG, activePartitions(2), changelogConfigs());

        final Rebalance shrunk = rebalance(application, counts("input", 2));

        assertEquals(tasks("0_0", "0_1"), shrunk.statefulTasks());
        assertEquals(partitions(COUNTS_CHANGELOG, 0, 1), shrunk.changelogTopics.preExistingNonSourceTopicBasedPartitions());
        assertEquals(2, partitionCount(COUNTS_CHANGELOG));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    public void changelogThatLostPartitionsOfExistingTasksIsRejected(final int remaining) throws Exception {
        final TopologyMetadata application = application(counting());
        rebalance(application, counts("input", 3));
        replaceTopic(COUNTS_CHANGELOG, activePartitions(remaining), changelogConfigs());

        // A changelog must cover every task of its subtopology.
        final StreamsException exception = assertThrows(StreamsException.class, () -> rebalance(application, counts("input", 3)));

        assertTrue(exception.getMessage().contains(COUNTS_CHANGELOG), exception.getMessage());
        assertTrue(exception.getMessage().contains("expected: 3; actual: " + remaining), exception.getMessage());
        assertEquals(remaining, partitionCount(COUNTS_CHANGELOG), "The application must not create the missing partitions");
    }

    @Test
    public void changelogThatLostPartitionsIsRejectedWhenTheSourceGrowsBack() throws Exception {
        final TopologyMetadata application = application(counting());
        rebalance(application, counts("input", 3));
        rebalance(application, counts("input", 2));
        replaceTopic(COUNTS_CHANGELOG, activePartitions(2), changelogConfigs());
        assertDoesNotThrow(() -> rebalance(application, counts("input", 2)));

        final StreamsException exception = assertThrows(StreamsException.class, () -> rebalance(application, counts("input", 3)));

        assertTrue(exception.getMessage().contains(COUNTS_CHANGELOG), exception.getMessage());
        assertTrue(exception.getMessage().contains("expected: 3; actual: 2"), exception.getMessage());
    }

    @ParameterizedTest
    @EnumSource(value = PartitionDrainState.class, names = "NOT_DRAINING", mode = EnumSource.Mode.EXCLUDE)
    public void changelogWithDrainingPartitionsStillCoversTheirTasks(final PartitionDrainState state) throws Exception {
        final TopologyMetadata application = application(counting());
        rebalance(application, counts("input", 3));
        replaceTopic(COUNTS_CHANGELOG, partitionsWithDrainingTail(3, 2, state), changelogConfigs());

        final Rebalance draining = rebalance(application, counts("input", 3));

        assertEquals(tasks("0_0", "0_1", "0_2"), draining.statefulTasks());
        assertEquals(partitions(COUNTS_CHANGELOG, 2), draining.changelogTopics.preExistingPartitionsFor(new TaskId(0, 2)));
    }

    @Test
    public void changelogOfRepartitionedAggregationIsNotReachedWhenTheRepartitionTopicNoLongerFits() throws Exception {
        final TopologyMetadata application = application(countingByNewKey());
        rebalance(application, counts("input", 3));
        // Both internal topics are stale after the source shrinks. The repartition topic is checked first and
        // fails the rebalance, so the changelog, which would be accepted with its surplus partition, is untouched.
        assertThrows(StreamsException.class, () -> rebalance(application, counts("input", 2)));

        assertEquals(3, partitionCount(COUNTS_CHANGELOG));
        assertEquals(3, partitionCount(COUNTS_REPARTITION));
    }

    private static Map<String, String> changelogConfigs() {
        return Collections.singletonMap(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT);
    }

    // ---------------------------------------------------------------------------------------------------------
    // Co-partitioned topics
    // ---------------------------------------------------------------------------------------------------------

    @Test
    public void joinedTopicsWithTheSamePartitionCountFormOneTaskPerPartition() {
        final Rebalance rebalance = rebalance(application(joining()), counts("left", 3, "right", 3));

        assertEquals(tasks("0_0", "0_1", "0_2"), rebalance.tasks());
        final Set<TopicPartition> lastTask = partitions("left", 2);
        lastTask.add(new TopicPartition("right", 2));
        assertEquals(lastTask, rebalance.partitionsForTask.get(new TaskId(0, 2)));
    }

    @Test
    public void joinedTopicsThatBothShrinkToTheSameCountStayCoPartitioned() {
        final TopologyMetadata application = application(joiningNextToARepartitionedAggregation());
        rebalance(application, counts3("left", 3, "right", 3, "input", 2));

        final Rebalance shrunk = rebalance(application, counts3("left", 2, "right", 2, "input", 2));

        final Set<String> joinTasks = shrunk.partitionsForTask.entrySet().stream()
            .filter(entry -> entry.getValue().stream().anyMatch(partition -> partition.topic().equals("left")))
            .map(entry -> entry.getKey().toString())
            .collect(Collectors.toCollection(TreeSet::new));
        assertEquals(2, joinTasks.size(), "Expected one join task per remaining partition: " + shrunk.partitionsForTask);
    }

    @Test
    public void joinedTopicsThatNoLongerMatchAreNotCheckedInTopologyWithoutRepartitionTopics() {
        final TopologyMetadata application = application(joining());
        rebalance(application, counts("left", 3, "right", 3));

        // The classic assignor checks the co-partitioning together with the repartition topics and skips the
        // check when the topology has none. The join then goes on with a task that reads one side only.
        final Rebalance shrunk = rebalance(application, counts("left", 3, "right", 2));

        assertEquals(tasks("0_0", "0_1", "0_2"), shrunk.tasks());
        assertEquals(partitions("left", 2), shrunk.partitionsForTask.get(new TaskId(0, 2)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"left", "right"})
    public void joinedTopicsThatNoLongerMatchAreRejectedWhenTheCoPartitioningIsChecked(final String shrunkTopic) {
        final TopologyMetadata application = application(joiningNextToARepartitionedAggregation());
        rebalance(application, counts3("left", 3, "right", 3, "input", 2));

        final Map<String, Integer> shrunk = counts3("left", 3, "right", 3, "input", 2);
        shrunk.put(shrunkTopic, 2);
        final TopologyException exception = assertThrows(TopologyException.class, () -> rebalance(application, shrunk));

        assertTrue(exception.getMessage().contains("Topics not co-partitioned"), exception.getMessage());
        assertTrue(exception.getMessage().contains("left=" + shrunk.get("left")), exception.getMessage());
        assertTrue(exception.getMessage().contains("right=" + shrunk.get("right")), exception.getMessage());
    }

    @Test
    public void enforcerRejectsJoinedTopicsOfWhichOnlyOneShrank() {
        final CopartitionedTopicsEnforcer enforcer = new CopartitionedTopicsEnforcer(LOG_PREFIX);
        final Set<String> joined = new HashSet<>(List.of("left", "right"));
        assertDoesNotThrow(() -> enforcer.enforce(joined, Collections.emptyMap(), cluster(counts("left", 3, "right", 3))));

        final TopologyException exception = assertThrows(TopologyException.class,
            () -> enforcer.enforce(joined, Collections.emptyMap(), cluster(counts("left", 3, "right", 2))));

        assertTrue(exception.getMessage().contains("Topics not co-partitioned: [{left=3, right=2}]"), exception.getMessage());
        assertDoesNotThrow(() -> enforcer.enforce(joined, Collections.emptyMap(), cluster(counts("left", 2, "right", 2))));
    }

    @Test
    public void enforcerGivesRepartitionTopicThePartitionCountOfTheShrunkTopicItIsJoinedWith() {
        final CopartitionedTopicsEnforcer enforcer = new CopartitionedTopicsEnforcer(LOG_PREFIX);
        final RepartitionTopicConfig repartition = new RepartitionTopicConfig("repartition", Collections.emptyMap());
        repartition.setNumberOfPartitions(3);

        enforcer.enforce(new HashSet<>(List.of("repartition", "right")), Collections.singletonMap("repartition", repartition),
            cluster(counts("right", 2)));

        assertEquals(2, repartition.numberOfPartitions().orElseThrow(AssertionError::new));
    }

    @Test
    public void enforcerRejectsRepartitionTopicWithConfiguredCountThatTheShrunkTopicNoLongerMatches() {
        final CopartitionedTopicsEnforcer enforcer = new CopartitionedTopicsEnforcer(LOG_PREFIX);
        final RepartitionTopicConfig repartition = new RepartitionTopicConfig("repartition", Collections.emptyMap(), 3, true);

        final TopologyException exception = assertThrows(TopologyException.class,
            () -> enforcer.enforce(new HashSet<>(List.of("repartition", "right")), Collections.singletonMap("repartition", repartition),
                cluster(counts("right", 2))));

        assertTrue(exception.getMessage().contains("Number of partitions [3] of repartition topic [repartition] doesn't match " +
            "number of partitions [2] of the source topic."), exception.getMessage());
    }

    @Test
    public void repartitionedJoinSideNoLongerFitsAfterTheOtherSideShrinks() throws Exception {
        final TopologyMetadata application = application(joiningARepartitionedStream());
        final Rebalance initial = rebalance(application, counts("left", 3, "right", 3));
        final String repartition = initial.partitionsForTask.values().stream()
            .flatMap(Set::stream)
            .map(TopicPartition::topic)
            .filter(topic -> topic.endsWith("-repartition"))
            .findFirst()
            .orElseThrow(AssertionError::new);
        assertEquals(3, partitionCount(repartition));

        // The repartition topic is joined with the right topic and must follow its partition count.
        final StreamsException exception = assertThrows(StreamsException.class, () -> rebalance(application, counts("left", 3, "right", 2)));

        assertTrue(exception.getMessage().contains(repartition), exception.getMessage());
        assertTrue(exception.getMessage().contains("expected: 2; actual: 3"), exception.getMessage());
    }

    @Test
    public void repartitionedJoinSideIsUnaffectedWhenOnlyItsOwnSourceShrinks() {
        final TopologyMetadata application = application(joiningARepartitionedStream());
        final Rebalance initial = rebalance(application, counts("left", 3, "right", 3));

        // The repartition topic keeps the count of the topic it is joined with, whatever its own source has.
        final Rebalance shrunk = rebalance(application, counts("left", 1, "right", 3));

        assertEquals(initial.tasks().size() - 2, shrunk.tasks().size(), "Only the tasks that read the shrunk source go: " + shrunk.tasks());
        assertFalse(shrunk.partitionsForTask.values().stream().flatMap(Set::stream)
            .anyMatch(partition -> partition.topic().equals("left") && partition.partition() > 0));
    }

    private static Map<String, Integer> counts3(final String first, final int firstPartitions,
                                                final String second, final int secondPartitions,
                                                final String third, final int thirdPartitions) {
        final Map<String, Integer> counts = counts(first, firstPartitions, second, secondPartitions);
        counts.put(third, thirdPartitions);
        return counts;
    }
}
