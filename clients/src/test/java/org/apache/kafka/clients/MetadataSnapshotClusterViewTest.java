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

import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.MetadataResponse.PartitionMetadata;

import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests of the two views of a {@link MetadataSnapshot}: the cluster view, with which partitions are selected and
 * from which a client can exclude partitions, and the cache of every partition with its leader, which is what
 * a producer sends already queued batches with.
 */
class MetadataSnapshotClusterViewTest {
    private static final String TOPIC = "orders";
    private static final String OTHER_TOPIC = "payments";
    private static final Uuid TOPIC_ID = Uuid.randomUuid();
    private static final Uuid OTHER_TOPIC_ID = Uuid.randomUuid();
    private static final Node NODE_0 = new Node(0, "localhost", 9092);
    private static final Node NODE_1 = new Node(1, "localhost", 9093);
    private static final Node NODE_2 = new Node(2, "localhost", 9094);
    /** What a producer uses: draining partitions are not offered to partition selection. */
    private static final Predicate<PartitionMetadata> NOT_DRAINING = partition -> !partition.isDraining;

    @Test
    void testDefaultSnapshotHidesNothing() {
        // The public constructor is the one of a client that excludes nothing, such as a consumer.
        MetadataSnapshot snapshot = new MetadataSnapshot("cluster", nodes(), fourPartitionsTwoDraining(),
            Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), NODE_0, topicIds());

        Cluster cluster = snapshot.cluster();
        assertEquals(4, cluster.partitionCountForTopic(TOPIC));
        assertEquals(4, cluster.availablePartitionsForTopic(TOPIC).size());
        for (int partition = 0; partition < 4; partition++) {
            assertEquals(NODE_0, cluster.leaderFor(tp(partition)));
            assertEquals(NODE_0, snapshot.leaderFor(tp(partition)));
        }
        assertEquals(cluster.partitionsForNode(0), snapshot.partitionsForNode(0));
        assertEquals(4, snapshot.partitionsForNode(0).size());
    }

    @Test
    void testPredicateExcludesPartitionsFromTheClusterView() {
        MetadataSnapshot snapshot = snapshot(fourPartitionsTwoDraining(), NOT_DRAINING);

        Cluster cluster = snapshot.cluster();
        assertEquals(Set.of(0, 1), partitionIds(cluster.partitionsForTopic(TOPIC)));
        assertEquals(Set.of(0, 1), partitionIds(cluster.availablePartitionsForTopic(TOPIC)));
        assertEquals(2, cluster.partitionCountForTopic(TOPIC));
        assertEquals(Set.of(0, 1), partitionIds(cluster.partitionsForNode(0)));
        for (int partition = 2; partition < 4; partition++) {
            assertNull(cluster.partition(tp(partition)));
            assertNull(cluster.leaderFor(tp(partition)));
        }
        assertEquals(Set.of(TOPIC), cluster.topics());
        assertEquals(TOPIC_ID, cluster.topicId(TOPIC));
    }

    @Test
    void testExcludedPartitionsStayCached() {
        MetadataSnapshot snapshot = snapshot(fourPartitionsTwoDraining(), NOT_DRAINING);

        for (int partition = 0; partition < 4; partition++) {
            PartitionMetadata cached = snapshot.partitionMetadata(tp(partition)).orElseThrow();
            assertEquals(partition >= 2, cached.isDraining);
            assertEquals(Optional.of(0), cached.leaderId);
            assertEquals(OptionalInt.of(5), snapshot.leaderEpochFor(tp(partition)));
        }
        assertEquals(TOPIC_ID, snapshot.topicIds().get(TOPIC));
        assertEquals(TOPIC, snapshot.topicNames().get(TOPIC_ID));
    }

    @Test
    void testHasPartitionCoversListedAndHiddenPartitions() {
        MetadataSnapshot snapshot = snapshot(fourPartitionsTwoDraining(), NOT_DRAINING);

        // Partitions 0 and 1 are in the cluster view, 2 and 3 are hidden from it: all four exist.
        for (int partition = 0; partition < 4; partition++)
            assertTrue(snapshot.hasPartition(tp(partition)), "Partition " + partition);
        assertFalse(snapshot.hasPartition(tp(4)));
        assertFalse(snapshot.hasPartition(new TopicPartition(OTHER_TOPIC, 0)));
    }

    @Test
    void testHasPartitionOfADefaultSnapshot() {
        MetadataSnapshot snapshot = new MetadataSnapshot("cluster", nodes(), fourPartitionsTwoDraining(),
            Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), NODE_0, topicIds());

        assertTrue(snapshot.hasPartition(tp(3)));
        assertFalse(snapshot.hasPartition(tp(4)));
    }

    @Test
    void testLeaderForAListedPartition() {
        MetadataSnapshot snapshot = snapshot(Arrays.asList(
            partition(TOPIC, 0, 1, false), partition(TOPIC, 1, 2, true)), NOT_DRAINING);

        assertEquals(NODE_1, snapshot.leaderFor(tp(0)));
        assertEquals(NODE_1, snapshot.cluster().leaderFor(tp(0)));
    }

    @Test
    void testLeaderForAHiddenPartition() {
        MetadataSnapshot snapshot = snapshot(Arrays.asList(
            partition(TOPIC, 0, 1, false), partition(TOPIC, 1, 2, true)), NOT_DRAINING);

        // The cluster view does not know the partition; the snapshot still knows where to send its batches.
        assertNull(snapshot.cluster().leaderFor(tp(1)));
        assertEquals(NODE_2, snapshot.leaderFor(tp(1)));
    }

    @Test
    void testLeaderForALeaderlessHiddenPartition() {
        MetadataSnapshot snapshot = snapshot(Arrays.asList(
            partition(TOPIC, 0, 1, false), partition(TOPIC, 1, null, true), partition(TOPIC, 2, 0, true)), NOT_DRAINING);

        assertNull(snapshot.leaderFor(tp(1)));
        assertTrue(snapshot.partitionMetadata(tp(1)).isPresent(), "The partition is cached, it just has no leader");
        assertEquals(NODE_0, snapshot.leaderFor(tp(2)));
    }

    @Test
    void testLeaderForAHiddenPartitionWhoseLeaderEndpointIsUnknown() {
        // The metadata names broker 9 as the leader, but the response did not list that broker.
        MetadataSnapshot snapshot = snapshot(Arrays.asList(
            partition(TOPIC, 0, 1, false), partition(TOPIC, 1, 9, true)), NOT_DRAINING);

        assertNull(snapshot.leaderFor(tp(1)));
        assertTrue(snapshot.partitionsForNode(9).isEmpty());
    }

    @Test
    void testLeaderForAListedLeaderlessPartition() {
        MetadataSnapshot snapshot = snapshot(Arrays.asList(
            partition(TOPIC, 0, null, false), partition(TOPIC, 1, 2, true)), NOT_DRAINING);

        assertNull(snapshot.leaderFor(tp(0)));
    }

    @Test
    void testLeaderForAnUnknownPartition() {
        MetadataSnapshot snapshot = snapshot(fourPartitionsTwoDraining(), NOT_DRAINING);

        assertNull(snapshot.leaderFor(tp(4)));
        assertNull(snapshot.leaderFor(new TopicPartition("unknown-topic", 0)));
        assertNull(snapshot(Collections.emptyList(), NOT_DRAINING).leaderFor(tp(0)));
    }

    @Test
    void testPartitionsForANodeWithOnlyListedPartitions() {
        MetadataSnapshot snapshot = snapshot(Arrays.asList(
            partition(TOPIC, 0, 0, false), partition(TOPIC, 1, 0, false), partition(TOPIC, 2, 1, true)), NOT_DRAINING);

        assertEquals(Set.of(0, 1), partitionIds(snapshot.partitionsForNode(0)));
        assertEquals(snapshot.cluster().partitionsForNode(0), snapshot.partitionsForNode(0));
    }

    @Test
    void testPartitionsForANodeWithOnlyHiddenPartitions() {
        MetadataSnapshot snapshot = snapshot(Arrays.asList(
            partition(TOPIC, 0, 0, false), partition(TOPIC, 1, 1, true), partition(TOPIC, 2, 1, true)), NOT_DRAINING);

        assertTrue(snapshot.cluster().partitionsForNode(1).isEmpty());
        assertEquals(Set.of(1, 2), partitionIds(snapshot.partitionsForNode(1)));
        assertEquals(2, snapshot.partitionsForNode(1).size());
    }

    @Test
    void testPartitionsForANodeWithListedAndHiddenPartitions() {
        MetadataSnapshot snapshot = snapshot(fourPartitionsTwoDraining(), NOT_DRAINING);

        List<PartitionInfo> partitions = snapshot.partitionsForNode(0);

        assertEquals(4, partitions.size(), "Every partition appears exactly once");
        assertEquals(Set.of(0, 1, 2, 3), partitionIds(partitions));
        // The listed partitions come first, in the order of the cluster view.
        assertEquals(snapshot.cluster().partitionsForNode(0), partitions.subList(0, 2));
        assertEquals(Set.of(2, 3), partitionIds(partitions.subList(2, 4)));
    }

    @Test
    void testPartitionsForANodeWithoutPartitions() {
        MetadataSnapshot snapshot = snapshot(fourPartitionsTwoDraining(), NOT_DRAINING);

        assertTrue(snapshot.partitionsForNode(1).isEmpty());
        assertTrue(snapshot.partitionsForNode(2).isEmpty());
        assertTrue(snapshot.partitionsForNode(77).isEmpty(), "A node that the metadata does not know");
        assertTrue(snapshot.partitionsForNode(-1).isEmpty());
    }

    @Test
    void testHiddenPartitionInfoHasLeaderAndReplicas() {
        MetadataSnapshot snapshot = snapshot(Arrays.asList(
            partition(TOPIC, 0, 0, false), partition(TOPIC, 1, 2, true)), NOT_DRAINING);

        PartitionInfo hidden = snapshot.partitionsForNode(2).get(0);

        assertEquals(TOPIC, hidden.topic());
        assertEquals(1, hidden.partition());
        assertEquals(NODE_2, hidden.leader());
        assertEquals(Arrays.asList(NODE_0, NODE_1, NODE_2), Arrays.asList(hidden.replicas()));
        assertEquals(Arrays.asList(NODE_0, NODE_1, NODE_2), Arrays.asList(hidden.inSyncReplicas()));
    }

    @Test
    void testHiddenPartitionsOfSeveralTopicsAndNodes() {
        MetadataSnapshot snapshot = snapshot(Arrays.asList(
            partition(TOPIC, 0, 0, false), partition(TOPIC, 1, 1, true), partition(TOPIC, 2, 2, true),
            partition(OTHER_TOPIC, 0, 1, false), partition(OTHER_TOPIC, 1, 1, true)), NOT_DRAINING);

        assertEquals(Set.of(new TopicPartition(TOPIC, 0)), topicPartitions(snapshot.partitionsForNode(0)));
        assertEquals(Set.of(new TopicPartition(TOPIC, 1), new TopicPartition(OTHER_TOPIC, 0),
            new TopicPartition(OTHER_TOPIC, 1)), topicPartitions(snapshot.partitionsForNode(1)));
        assertEquals(Set.of(new TopicPartition(TOPIC, 2)), topicPartitions(snapshot.partitionsForNode(2)));
        assertEquals(NODE_1, snapshot.leaderFor(new TopicPartition(OTHER_TOPIC, 1)));
        assertEquals(1, snapshot.cluster().partitionCountForTopic(TOPIC));
        assertEquals(1, snapshot.cluster().partitionCountForTopic(OTHER_TOPIC));
    }

    @Test
    void testTopicWithOnlyHiddenPartitionsHasNoPartitionInTheView() {
        MetadataSnapshot snapshot = snapshot(Arrays.asList(
            partition(TOPIC, 0, 0, true), partition(TOPIC, 1, 0, true)), NOT_DRAINING);

        assertTrue(snapshot.cluster().partitionsForTopic(TOPIC).isEmpty());
        assertNull(snapshot.cluster().partitionCountForTopic(TOPIC));
        assertEquals(TOPIC_ID, snapshot.topicIds().get(TOPIC), "The topic itself stays known");
        assertEquals(Set.of(0, 1), partitionIds(snapshot.partitionsForNode(0)));
        assertEquals(NODE_0, snapshot.leaderFor(tp(0)));
    }

    @Test
    void testLeaderEpochOfHiddenPartitions() {
        MetadataSnapshot snapshot = snapshot(Arrays.asList(
            partition(TOPIC, 0, 0, false),
            new PartitionMetadata(Errors.NONE, tp(1), Optional.of(0), Optional.of(42), replicas(), replicas(),
                Collections.emptyList(), true),
            new PartitionMetadata(Errors.NONE, tp(2), Optional.of(0), Optional.empty(), replicas(), replicas(),
                Collections.emptyList(), true)), NOT_DRAINING);

        assertEquals(OptionalInt.of(42), snapshot.leaderEpochFor(tp(1)));
        assertEquals(OptionalInt.empty(), snapshot.leaderEpochFor(tp(2)));
        assertEquals(OptionalInt.empty(), snapshot.leaderEpochFor(tp(3)));
    }

    @Test
    void testReturnedListIsNotSharedWithTheSnapshot() {
        MetadataSnapshot snapshot = snapshot(fourPartitionsTwoDraining(), NOT_DRAINING);
        List<PartitionInfo> first = snapshot.partitionsForNode(0);

        try {
            first.clear();
        } catch (UnsupportedOperationException e) {
            // An unmodifiable list is fine as well.
        }

        assertEquals(4, snapshot.partitionsForNode(0).size());
        assertEquals(2, snapshot.cluster().partitionsForNode(0).size());
    }

    @Test
    void testMergeWithoutAPredicateKeepsThePredicateOfTheSnapshot() {
        MetadataSnapshot snapshot = snapshot(fourPartitionsTwoDraining(), NOT_DRAINING);

        // A partial update for another topic, one of whose partitions is draining.
        MetadataSnapshot merged = snapshot.mergeWith("cluster", nodes(),
            Arrays.asList(partition(OTHER_TOPIC, 0, 1, false), partition(OTHER_TOPIC, 1, 1, true)),
            Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), NODE_0,
            Collections.singletonMap(OTHER_TOPIC, OTHER_TOPIC_ID), (topic, isInternal) -> true);

        assertEquals(2, merged.cluster().partitionCountForTopic(TOPIC), "The retained topic keeps its hidden partitions hidden");
        assertEquals(1, merged.cluster().partitionCountForTopic(OTHER_TOPIC), "The new topic is filtered in the same way");
        assertEquals(NODE_0, merged.leaderFor(tp(3)));
        assertEquals(NODE_1, merged.leaderFor(new TopicPartition(OTHER_TOPIC, 1)));
        assertEquals(Set.of(0, 1, 2, 3), partitionIds(merged.partitionsForNode(0)));
        assertEquals(2, merged.partitionsForNode(1).size());
    }

    @Test
    void testMergeOfADefaultSnapshotHidesNothing() {
        MetadataSnapshot snapshot = new MetadataSnapshot("cluster", nodes(), fourPartitionsTwoDraining(),
            Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), NODE_0, topicIds());

        MetadataSnapshot merged = snapshot.mergeWith("cluster", nodes(),
            Collections.singletonList(partition(OTHER_TOPIC, 0, 1, true)),
            Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), NODE_0,
            Collections.singletonMap(OTHER_TOPIC, OTHER_TOPIC_ID), (topic, isInternal) -> true);

        assertEquals(4, merged.cluster().partitionCountForTopic(TOPIC));
        assertEquals(1, merged.cluster().partitionCountForTopic(OTHER_TOPIC));
        assertEquals(merged.cluster().partitionsForNode(1), merged.partitionsForNode(1));
    }

    @Test
    void testMergeWithAnExplicitPredicateAppliesItToRetainedAndAddedPartitions() {
        // The snapshot was built without a predicate, so it lists the draining partitions.
        MetadataSnapshot snapshot = new MetadataSnapshot("cluster", nodes(), fourPartitionsTwoDraining(),
            Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), NODE_0, topicIds());
        assertEquals(4, snapshot.cluster().partitionCountForTopic(TOPIC));

        MetadataSnapshot merged = snapshot.mergeWith("cluster", nodes(),
            Collections.singletonList(partition(OTHER_TOPIC, 0, 1, true)),
            Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), NODE_0,
            Collections.singletonMap(OTHER_TOPIC, OTHER_TOPIC_ID), (topic, isInternal) -> true, NOT_DRAINING);

        assertEquals(2, merged.cluster().partitionCountForTopic(TOPIC));
        assertNull(merged.cluster().partitionCountForTopic(OTHER_TOPIC));
        assertEquals(NODE_0, merged.leaderFor(tp(2)));
        assertEquals(NODE_1, merged.leaderFor(new TopicPartition(OTHER_TOPIC, 0)));
        // The explicit predicate is the one of the merged snapshot from then on.
        MetadataSnapshot mergedAgain = merged.mergeWith("cluster", nodes(), Collections.emptyList(),
            Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), NODE_0, Collections.emptyMap(),
            (topic, isInternal) -> true);
        assertEquals(2, mergedAgain.cluster().partitionCountForTopic(TOPIC));
    }

    @Test
    void testMergeWithAPredicateThatListsEverythingUnhidesPartitions() {
        MetadataSnapshot snapshot = snapshot(fourPartitionsTwoDraining(), NOT_DRAINING);

        MetadataSnapshot merged = snapshot.mergeWith("cluster", nodes(), Collections.emptyList(),
            Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), NODE_0, Collections.emptyMap(),
            (topic, isInternal) -> true, partition -> true);

        assertEquals(4, merged.cluster().partitionCountForTopic(TOPIC));
        assertEquals(4, merged.partitionsForNode(0).size(), "A partition is either listed or hidden, never both");
        assertEquals(merged.cluster().partitionsForNode(0), merged.partitionsForNode(0));
    }

    @Test
    void testMergeMovesAPartitionBetweenTheViewAndTheHiddenSet() {
        MetadataSnapshot snapshot = snapshot(fourPartitionsTwoDraining(), NOT_DRAINING);

        // Partition 2 is reopened, partition 1 starts draining.
        MetadataSnapshot merged = snapshot.mergeWith("cluster", nodes(),
            Arrays.asList(partition(TOPIC, 2, 0, false), partition(TOPIC, 1, 0, true)),
            Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), NODE_0, topicIds(),
            (topic, isInternal) -> true);

        assertEquals(Set.of(0, 2), partitionIds(merged.cluster().partitionsForTopic(TOPIC)));
        assertEquals(4, merged.partitionsForNode(0).size());
        assertEquals(Set.of(0, 1, 2, 3), partitionIds(merged.partitionsForNode(0)));
        assertFalse(merged.partitionMetadata(tp(2)).orElseThrow().isDraining);
        assertTrue(merged.partitionMetadata(tp(1)).orElseThrow().isDraining);
        // The snapshot that was merged from is unchanged.
        assertEquals(Set.of(0, 1), partitionIds(snapshot.cluster().partitionsForTopic(TOPIC)));
    }

    @Test
    void testMergeMovesAHiddenPartitionToItsNewLeader() {
        MetadataSnapshot snapshot = snapshot(fourPartitionsTwoDraining(), NOT_DRAINING);

        MetadataSnapshot merged = snapshot.mergeWith("cluster", nodes(),
            Collections.singletonList(partition(TOPIC, 3, 2, true)),
            Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), NODE_0, topicIds(),
            (topic, isInternal) -> true);

        assertEquals(NODE_2, merged.leaderFor(tp(3)));
        assertEquals(Set.of(3), partitionIds(merged.partitionsForNode(2)));
        assertEquals(Set.of(0, 1, 2), partitionIds(merged.partitionsForNode(0)));
        assertEquals(NODE_0, snapshot.leaderFor(tp(3)), "The snapshot that was merged from is unchanged");
    }

    @Test
    void testMergeDropsTheHiddenPartitionsOfATopicThatIsNotRetained() {
        MetadataSnapshot snapshot = snapshot(Arrays.asList(
            partition(TOPIC, 0, 0, false), partition(TOPIC, 1, 0, true),
            partition(OTHER_TOPIC, 0, 1, false), partition(OTHER_TOPIC, 1, 1, true)), NOT_DRAINING);

        MetadataSnapshot merged = snapshot.mergeWith("cluster", nodes(), Collections.emptyList(),
            Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), NODE_0, Collections.emptyMap(),
            (topic, isInternal) -> topic.equals(OTHER_TOPIC));

        assertNull(merged.leaderFor(tp(1)));
        assertTrue(merged.partitionMetadata(tp(1)).isEmpty());
        assertTrue(merged.partitionsForNode(0).isEmpty());
        assertEquals(2, merged.partitionsForNode(1).size());
        assertEquals(NODE_1, merged.leaderFor(new TopicPartition(OTHER_TOPIC, 1)));
    }

    @Test
    void testMergeThatDescribesATopicAgainDropsItsPartitionsThatAreNoLongerListed() {
        // As Metadata does for a partial update: a topic in the response is replaced, not merged.
        MetadataSnapshot snapshot = snapshot(fourPartitionsTwoDraining(), NOT_DRAINING);

        MetadataSnapshot merged = snapshot.mergeWith("cluster", nodes(),
            Arrays.asList(partition(TOPIC, 0, 0, false), partition(TOPIC, 1, 0, false), partition(TOPIC, 2, 0, true)),
            Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), NODE_0, topicIds(),
            (topic, isInternal) -> !topic.equals(TOPIC));

        // Partition 3 has been removed.
        assertNull(merged.leaderFor(tp(3)));
        assertEquals(Set.of(0, 1, 2), partitionIds(merged.partitionsForNode(0)));
        assertEquals(NODE_0, merged.leaderFor(tp(2)));
    }

    @Test
    void testSnapshotWithAnExplicitClusterUsesThatClusterAsItsView() {
        Cluster explicit = new Cluster("cluster", nodes().values(),
            Collections.singletonList(new PartitionInfo(TOPIC, 0, NODE_1, new Node[] {NODE_1}, new Node[] {NODE_1})),
            Collections.emptySet(), Collections.emptySet());

        MetadataSnapshot snapshot = new MetadataSnapshot("cluster", nodes(), fourPartitionsTwoDraining(),
            Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), NODE_0, topicIds(), explicit);

        assertSame(explicit, snapshot.cluster());
        // Leaders and partitions of a node come from the given cluster; nothing is hidden next to it.
        assertEquals(NODE_1, snapshot.leaderFor(tp(0)));
        assertNull(snapshot.leaderFor(tp(3)));
        assertEquals(explicit.partitionsForNode(1), snapshot.partitionsForNode(1));
        assertTrue(snapshot.partitionsForNode(0).isEmpty());
        // The partition metadata is still the one that was passed in.
        assertTrue(snapshot.partitionMetadata(tp(3)).orElseThrow().isDraining);
        assertEquals(OptionalInt.of(5), snapshot.leaderEpochFor(tp(3)));
    }

    @Test
    void testEmptyAndBootstrapSnapshots() {
        MetadataSnapshot empty = MetadataSnapshot.empty();
        assertNull(empty.leaderFor(tp(0)));
        assertTrue(empty.partitionsForNode(0).isEmpty());

        MetadataSnapshot bootstrap = MetadataSnapshot.bootstrap(
            Collections.singletonList(new InetSocketAddress("localhost", 9092)));
        assertNull(bootstrap.leaderFor(tp(0)));
        assertTrue(bootstrap.partitionsForNode(-1).isEmpty());
        assertEquals(1, bootstrap.cluster().nodes().size());
    }

    @Test
    void testPredicateOnSomethingOtherThanTheDrainFlag() {
        // The snapshot does not know about draining; it hides whatever the client's predicate rejects.
        MetadataSnapshot snapshot = snapshot(fourPartitionsTwoDraining(), partition -> partition.partition() % 2 == 0);

        assertEquals(Set.of(0, 2), partitionIds(snapshot.cluster().partitionsForTopic(TOPIC)));
        assertEquals(NODE_0, snapshot.leaderFor(tp(1)));
        assertEquals(NODE_0, snapshot.leaderFor(tp(3)));
        assertEquals(4, snapshot.partitionsForNode(0).size());
    }

    @Test
    void testPredicateThatRejectsEverything() {
        MetadataSnapshot snapshot = snapshot(fourPartitionsTwoDraining(), partition -> false);

        assertTrue(snapshot.cluster().partitionsForNode(0).isEmpty());
        assertEquals(4, snapshot.partitionsForNode(0).size());
        for (int partition = 0; partition < 4; partition++)
            assertEquals(NODE_0, snapshot.leaderFor(tp(partition)));
    }

    private static MetadataSnapshot snapshot(Collection<PartitionMetadata> partitions, Predicate<PartitionMetadata> inClusterView) {
        return new MetadataSnapshot("cluster", nodes(), partitions, Collections.emptySet(), Collections.emptySet(),
            Collections.emptySet(), NODE_0, topicIds(), inClusterView);
    }

    private static List<PartitionMetadata> fourPartitionsTwoDraining() {
        List<PartitionMetadata> partitions = new ArrayList<>();
        for (int partition = 0; partition < 4; partition++)
            partitions.add(partition(TOPIC, partition, 0, partition >= 2));
        return partitions;
    }

    private static PartitionMetadata partition(String topic, int partition, Integer leaderId, boolean draining) {
        return new PartitionMetadata(Errors.NONE, new TopicPartition(topic, partition), Optional.ofNullable(leaderId),
            Optional.of(5), replicas(), replicas(), Collections.emptyList(), draining);
    }

    private static List<Integer> replicas() {
        return Arrays.asList(0, 1, 2);
    }

    private static Map<Integer, Node> nodes() {
        Map<Integer, Node> nodes = new HashMap<>();
        nodes.put(0, NODE_0);
        nodes.put(1, NODE_1);
        nodes.put(2, NODE_2);
        return nodes;
    }

    private static Map<String, Uuid> topicIds() {
        Map<String, Uuid> topicIds = new HashMap<>();
        topicIds.put(TOPIC, TOPIC_ID);
        topicIds.put(OTHER_TOPIC, OTHER_TOPIC_ID);
        return topicIds;
    }

    private static TopicPartition tp(int partition) {
        return new TopicPartition(TOPIC, partition);
    }

    private static Set<Integer> partitionIds(List<PartitionInfo> partitions) {
        return partitions.stream().map(PartitionInfo::partition).collect(Collectors.toSet());
    }

    private static Set<TopicPartition> topicPartitions(List<PartitionInfo> partitions) {
        Set<TopicPartition> result = new HashSet<>();
        partitions.forEach(partition -> result.add(new TopicPartition(partition.topic(), partition.partition())));
        return result;
    }
}
