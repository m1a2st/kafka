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
package org.apache.kafka.clients.producer.internals;

import org.apache.kafka.clients.Metadata;
import org.apache.kafka.clients.MetadataSnapshot;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.internals.ClusterResourceListeners;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.RequestTestUtils;
import org.apache.kafka.common.utils.internals.LogContext;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProducerMetadataDeletionReviewTest {
    private static final String TOPIC = "metadata-deletion-review";
    private static final String OTHER_TOPIC = "other-topic";
    private static final Uuid TOPIC_ID = Uuid.randomUuid();
    private static final Uuid OTHER_TOPIC_ID = Uuid.randomUuid();
    private static final Node BROKER = new Node(0, "localhost", 9092);

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testOlderDrainCannotEvictNewerActivePartition(boolean partialUpdate) {
        ProducerMetadata metadata = producerMetadata();
        // A reopened partition is already known at epoch 10. Another broker still has
        // the earlier draining image at epoch 9.
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 10), false, 0);
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 9), partialUpdate, 1);

        assertEquals(Set.of(0, 1, 2, 3), partitionIds(metadata),
            "An older leader epoch must not remove a newer active partition from producer routing");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testOlderActiveMetadataCannotRestoreDrainingPartitions(boolean partialUpdate) {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 8), false, 0);
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 9), false, 1);
        assertEquals(Set.of(0, 1), partitionIds(metadata));

        // Reconnect to a lagging broker after observing the newer drain image.
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 8), partialUpdate, 2);

        assertEquals(Set.of(0, 1), partitionIds(metadata),
            "Stale active metadata must not make a known draining partition writable again");
    }

    @Test
    void testDrainingMetadataErrorStillRequestsRefreshAndFencesOlderEpoch() {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 8), false, 0);
        MetadataResponse drainingResponse = response(TOPIC_ID, 2, 9);
        drainingResponse.data().topics().find(TOPIC).partitions().get(2)
            .setErrorCode(Errors.NOT_LEADER_OR_FOLLOWER.code());

        metadata.updateWithCurrentRequestVersion(drainingResponse, false, 1);

        assertTrue(metadata.updateRequested(), "Routing exclusion must not suppress invalid-metadata retries");
        assertEquals(Optional.of(9), metadata.lastSeenLeaderEpoch(new TopicPartition(TOPIC, 2)));
        assertEquals(Set.of(0, 1), partitionIds(metadata));
    }

    @Test
    void testCancelDrainRestoresOnlyTheReopenedPrefix() {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 3), false, 0);
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 4), false, 1);
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 3, 4), true, 2);

        assertEquals(Set.of(0, 1, 2), partitionIds(metadata));
        assertFalse(metadata.partitionMetadataIfCurrent(new TopicPartition(TOPIC, 2)).orElseThrow().isDraining);
        // The partition that keeps draining stays cached, outside the view that partitions are selected from.
        assertTrue(metadata.partitionMetadataIfCurrent(new TopicPartition(TOPIC, 3)).orElseThrow().isDraining);
        assertNull(metadata.fetch().partition(new TopicPartition(TOPIC, 3)));
    }

    @Test
    void testRecreatedTopicCanUseLowerLeaderEpochAfterDrain() {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 20), false, 0);
        Uuid recreatedTopicId = Uuid.randomUuid();

        metadata.updateWithCurrentRequestVersion(response(recreatedTopicId, 4, 0), false, 1);

        assertEquals(recreatedTopicId, metadata.fetch().topicId(TOPIC));
        assertEquals(Set.of(0, 1, 2, 3), partitionIds(metadata));
        assertEquals(Optional.of(0), metadata.lastSeenLeaderEpoch(new TopicPartition(TOPIC, 0)));
    }

    @Test
    void testFetchLeadershipUpdatePreservesReadableDrainingState() {
        Metadata metadata = new Metadata(0, 0, 60000, new LogContext(), new ClusterResourceListeners());
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 5), false, 0);
        TopicPartition drainingPartition = new TopicPartition(TOPIC, 3);
        Node newLeader = new Node(1, "localhost", 9093);

        assertEquals(Set.of(drainingPartition), metadata.updatePartitionLeadership(
            Map.of(drainingPartition, new Metadata.LeaderIdAndEpoch(Optional.of(1), Optional.of(6))),
            List.of(newLeader)));

        assertEquals(4, metadata.fetch().partitionCountForTopic(TOPIC));
        MetadataResponse.PartitionMetadata partition = metadata.partitionMetadataIfCurrent(drainingPartition).orElseThrow();
        assertTrue(partition.isDraining);
        assertEquals(Optional.of(1), partition.leaderId);
        assertEquals(Optional.of(6), partition.leaderEpoch);
    }

    @Test
    void testDrainWithUnchangedLeaderEpochIsApplied() {
        // Starting a drain does not change the leader epoch of the partition.
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 7), false, 0);

        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 7), false, 1);

        assertEquals(Set.of(0, 1), partitionIds(metadata));
        assertEquals(Optional.of(7), metadata.lastSeenLeaderEpoch(new TopicPartition(TOPIC, 3)));
    }

    @Test
    void testReopenWithUnchangedLeaderEpochIsApplied() {
        // Cancelling a drain does not change the leader epoch either.
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 7), false, 0);
        assertEquals(Set.of(0, 1), partitionIds(metadata));

        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 7), false, 1);

        assertEquals(Set.of(0, 1, 2, 3), partitionIds(metadata));
        assertEquals(4, metadata.fetch().availablePartitionsForTopic(TOPIC).size());
    }

    @Test
    void testDrainReopenAndDrainAgain() {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 1), false, 0);
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 2), false, 1);
        assertEquals(Set.of(0, 1), partitionIds(metadata));
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 3), false, 2);
        assertEquals(Set.of(0, 1, 2, 3), partitionIds(metadata));
        // A second request drains a longer tail.
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 1, 4), false, 3);
        assertEquals(Set.of(0), partitionIds(metadata));
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 3, 5), false, 4);
        assertEquals(Set.of(0, 1, 2), partitionIds(metadata));
    }

    @Test
    void testExtendingADrainExcludesTheAddedPartitions() {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 3, 1), false, 0);
        assertEquals(Set.of(0, 1, 2), partitionIds(metadata));

        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 1, 1), false, 1);

        assertEquals(Set.of(0), partitionIds(metadata));
    }

    @Test
    void testDrainingPartitionEpochIsTrackedWhileItIsExcluded() {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 9), false, 0);
        TopicPartition drainingPartition = new TopicPartition(TOPIC, 3);
        assertEquals(Optional.of(9), metadata.lastSeenLeaderEpoch(drainingPartition));
        assertEquals(Optional.of(9), metadata.partitionMetadataIfCurrent(drainingPartition).orElseThrow().leaderEpoch);
        assertEquals(OptionalInt.of(9), metadata.fetchMetadataSnapshot().leaderEpochFor(drainingPartition));

        // A leader change during the drain is still recorded, so that a later reopen cannot be undone
        // by a response that predates the leader change.
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 12), false, 1);
        assertEquals(Optional.of(12), metadata.lastSeenLeaderEpoch(drainingPartition));
        assertEquals(OptionalInt.of(12), metadata.fetchMetadataSnapshot().leaderEpochFor(drainingPartition));

        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 11), false, 2);
        assertEquals(Set.of(0, 1), partitionIds(metadata), "A response older than the tracked epoch must not reopen the partition");
        assertTrue(metadata.partitionMetadataIfCurrent(drainingPartition).orElseThrow().isDraining,
            "The cached entry of epoch 12 is kept");

        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 12), false, 3);
        assertEquals(Set.of(0, 1, 2, 3), partitionIds(metadata));
        assertFalse(metadata.partitionMetadataIfCurrent(drainingPartition).orElseThrow().isDraining);
    }

    @Test
    void testEveryPartitionDrainingLeavesNothingToRouteTo() {
        // DeletePartitions always keeps partition 0, but the client must not fail on such a response.
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 1), false, 0);

        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 0, 2), false, 1);

        assertTrue(metadata.fetch().partitionsForTopic(TOPIC).isEmpty());
        assertTrue(metadata.fetch().availablePartitionsForTopic(TOPIC).isEmpty());
        assertNull(metadata.fetch().partitionCountForTopic(TOPIC));
        assertEquals(TOPIC_ID, metadata.topicIds().get(TOPIC), "The topic itself is still known");

        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 1, 3), false, 2);
        assertEquals(Set.of(0), partitionIds(metadata));
    }

    @Test
    void testPhysicalRemovalAfterTheDrainKeepsTheActivePartitions() {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 4, 5), false, 0);
        assertEquals(Set.of(0, 1), partitionIds(metadata));

        // Removal proceeds from the highest ID down: first partition 3, then partition 2.
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 3, 5), false, 1);
        assertEquals(Set.of(0, 1), partitionIds(metadata));
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 2, 5), false, 2);

        assertEquals(Set.of(0, 1), partitionIds(metadata));
        assertEquals(2, metadata.fetch().partitionCountForTopic(TOPIC));
        assertFalse(metadata.updateRequested(), "A removed partition is not an error that needs a refresh");
    }

    @Test
    void testRecreatedPartitionWithAHigherLeaderEpochIsRoutable() {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 4, 9), false, 0);
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 2, 9), false, 1);

        // CreatePartitions creates IDs 2 and 3 again; their leader epochs continue after the removed ones.
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 4, 10), false, 2);

        assertEquals(Set.of(0, 1, 2, 3), partitionIds(metadata));
        assertEquals(Optional.of(10), metadata.lastSeenLeaderEpoch(new TopicPartition(TOPIC, 3)));
    }

    @Test
    void testLeaderEpochBelowTheRemovedPartitionIsTreatedAsStale() {
        // The reason why a recreated partition continues the leader epochs of the removed one: the client
        // remembers the last epoch that it saw for the ID and ignores anything older.
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 4, 9), false, 0);
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 2, 9), false, 1);

        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 4, 3), false, 2);

        assertEquals(Set.of(), partitionIds(metadata).stream().filter(id -> id >= 2).collect(Collectors.toSet()));
        assertEquals(Optional.of(9), metadata.lastSeenLeaderEpoch(new TopicPartition(TOPIC, 3)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testOnlyTheDrainingTopicIsFiltered(boolean partialUpdate) {
        ProducerMetadata metadata = producerMetadata();
        metadata.add(OTHER_TOPIC, 0);
        metadata.updateWithCurrentRequestVersion(response(4, 4, 3, 3, 1), false, 0);

        metadata.updateWithCurrentRequestVersion(response(2, 4, 3, 3, 2), partialUpdate, 1);

        assertEquals(Set.of(0, 1), partitionIds(metadata));
        assertEquals(3, metadata.fetch().partitionCountForTopic(OTHER_TOPIC));
        assertEquals(3, metadata.fetch().availablePartitionsForTopic(OTHER_TOPIC).size());
    }

    @Test
    void testPartialUpdateOfAnotherTopicKeepsTheExclusion() {
        ProducerMetadata metadata = producerMetadata();
        metadata.add(OTHER_TOPIC, 0);
        metadata.updateWithCurrentRequestVersion(response(2, 4, 3, 3, 1), false, 0);
        assertEquals(Set.of(0, 1), partitionIds(metadata));

        // A partial update that only describes the other topic merges with the cached view.
        MetadataResponse otherOnly = RequestTestUtils.metadataResponse(List.of(BROKER), "review-cluster", 0, List.of(
            topicMetadata(OTHER_TOPIC, OTHER_TOPIC_ID, 3, 3, 2)));
        metadata.updateWithCurrentRequestVersion(otherOnly, true, 1);

        assertEquals(Set.of(0, 1), partitionIds(metadata), "Draining partitions must stay out of the cluster view");
        assertEquals(3, metadata.fetch().partitionCountForTopic(OTHER_TOPIC));
    }

    @ParameterizedTest
    @ValueSource(shorts = {9, 12, 13})
    void testMetadataWithoutTheDrainFlagKeepsEveryRetainedPartitionRoutable(short version) {
        // A broker that answers with a version below 14 cannot mark the draining partitions.
        ProducerMetadata metadata = producerMetadata();
        MetadataResponse response = response(TOPIC_ID, 2, 5);

        metadata.updateWithCurrentRequestVersion(
            MetadataResponse.parse(MessageUtil.toByteBufferAccessor(response.data(), version), version), false, 0);

        assertEquals(Set.of(0, 1, 2, 3), partitionIds(metadata));
    }

    @Test
    void testMetadataVersionFourteenRoundTripExcludesTheDrainingTail() {
        ProducerMetadata metadata = producerMetadata();
        MetadataResponse response = response(TOPIC_ID, 2, 5);

        metadata.updateWithCurrentRequestVersion(
            MetadataResponse.parse(MessageUtil.toByteBufferAccessor(response.data(), (short) 14), (short) 14), false, 0);

        assertEquals(Set.of(0, 1), partitionIds(metadata));
    }

    @Test
    void testLeadershipUpdateForADrainingPartitionIsCachedOutsideTheClusterView() {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 5), false, 0);
        Node newLeader = new Node(1, "localhost", 9093);
        TopicPartition drainingPartition = new TopicPartition(TOPIC, 3);

        // A produce response can carry the new leader of a draining partition whose batch was rejected.
        Set<TopicPartition> updated = metadata.updatePartitionLeadership(Map.of(
            drainingPartition, new Metadata.LeaderIdAndEpoch(Optional.of(1), Optional.of(6)),
            new TopicPartition(TOPIC, 1), new Metadata.LeaderIdAndEpoch(Optional.of(1), Optional.of(6))),
            List.of(newLeader));

        assertEquals(Set.of(drainingPartition, new TopicPartition(TOPIC, 1)), updated);
        // Routing is unchanged: the partition is still not offered to partition selection.
        assertEquals(Set.of(0, 1), partitionIds(metadata));
        assertEquals(newLeader, metadata.fetch().leaderFor(new TopicPartition(TOPIC, 1)));
        assertNull(metadata.fetch().leaderFor(drainingPartition));
        assertNull(metadata.fetch().partition(drainingPartition));
        // Delivery of what is already queued follows the new leader.
        MetadataResponse.PartitionMetadata cached = metadata.partitionMetadataIfCurrent(drainingPartition).orElseThrow();
        assertTrue(cached.isDraining);
        assertEquals(Optional.of(1), cached.leaderId);
        assertEquals(Optional.of(6), cached.leaderEpoch);
        assertEquals(newLeader, metadata.fetchMetadataSnapshot().leaderFor(drainingPartition));
        assertEquals(OptionalInt.of(6), metadata.fetchMetadataSnapshot().leaderEpochFor(drainingPartition));
        assertEquals(Optional.of(6), metadata.lastSeenLeaderEpoch(drainingPartition));
        assertEquals(newLeader, metadata.currentLeader(drainingPartition).leader.orElseThrow());
    }

    @Test
    void testStaleLeadershipUpdateForADrainingPartitionIsRejected() {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 5), false, 0);
        Node otherBroker = new Node(1, "localhost", 9093);
        TopicPartition drainingPartition = new TopicPartition(TOPIC, 3);

        // The same epoch and an older epoch are both not newer than what is cached.
        assertEquals(Set.of(), metadata.updatePartitionLeadership(Map.of(
            drainingPartition, new Metadata.LeaderIdAndEpoch(Optional.of(1), Optional.of(5))), List.of(otherBroker)));
        assertEquals(Set.of(), metadata.updatePartitionLeadership(Map.of(
            drainingPartition, new Metadata.LeaderIdAndEpoch(Optional.of(1), Optional.of(4))), List.of(otherBroker)));

        assertEquals(BROKER, metadata.fetchMetadataSnapshot().leaderFor(drainingPartition));
        assertEquals(OptionalInt.of(5), metadata.fetchMetadataSnapshot().leaderEpochFor(drainingPartition));
    }

    @Test
    void testIncompleteLeadershipUpdateForADrainingPartitionIsRejected() {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 5), false, 0);
        Node otherBroker = new Node(1, "localhost", 9093);
        TopicPartition drainingPartition = new TopicPartition(TOPIC, 3);

        // No epoch, no leader, or a leader whose endpoint is not supplied.
        assertEquals(Set.of(), metadata.updatePartitionLeadership(Map.of(
            drainingPartition, new Metadata.LeaderIdAndEpoch(Optional.of(1), Optional.empty())), List.of(otherBroker)));
        assertEquals(Set.of(), metadata.updatePartitionLeadership(Map.of(
            drainingPartition, new Metadata.LeaderIdAndEpoch(Optional.empty(), Optional.of(9))), List.of(otherBroker)));
        assertEquals(Set.of(), metadata.updatePartitionLeadership(Map.of(
            drainingPartition, new Metadata.LeaderIdAndEpoch(Optional.of(7), Optional.of(9))), List.of(otherBroker)));

        assertEquals(BROKER, metadata.fetchMetadataSnapshot().leaderFor(drainingPartition));
    }

    @Test
    void testLeadershipUpdateDoesNotMoveADrainingPartitionIntoTheClusterView() {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 1, 5), false, 0);
        Node newLeader = new Node(1, "localhost", 9093);

        // Leadership updates for all three draining partitions, one after another.
        for (int partition = 1; partition < 4; partition++) {
            metadata.updatePartitionLeadership(Map.of(new TopicPartition(TOPIC, partition),
                new Metadata.LeaderIdAndEpoch(Optional.of(1), Optional.of(6))), List.of(newLeader));
            assertEquals(Set.of(0), partitionIds(metadata));
        }

        assertEquals(1, metadata.fetch().partitionCountForTopic(TOPIC));
        assertEquals(3, metadata.fetchMetadataSnapshot().partitionsForNode(newLeader.id()).size());
        assertEquals(1, metadata.fetchMetadataSnapshot().partitionsForNode(BROKER.id()).size());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDrainingPartitionsStayCachedWithTheirLeader(boolean partialUpdate) {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 5), false, 0);

        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 5), partialUpdate, 1);

        // The view for partition selection lists the active partitions only ...
        Cluster cluster = metadata.fetch();
        assertEquals(Set.of(0, 1), partitionIds(metadata));
        assertEquals(2, cluster.partitionCountForTopic(TOPIC));
        assertEquals(2, cluster.availablePartitionsForTopic(TOPIC).size());
        assertEquals(2, cluster.partitionsForNode(BROKER.id()).size());
        // ... while all four are cached with their leader, for the batches that are already queued.
        MetadataSnapshot snapshot = metadata.fetchMetadataSnapshot();
        for (int partition = 0; partition < 4; partition++) {
            TopicPartition tp = new TopicPartition(TOPIC, partition);
            assertEquals(partition >= 2, metadata.partitionMetadataIfCurrent(tp).orElseThrow().isDraining);
            assertEquals(BROKER, snapshot.leaderFor(tp));
            assertEquals(OptionalInt.of(5), snapshot.leaderEpochFor(tp));
            assertEquals(partition >= 2, cluster.partition(tp) == null);
            assertEquals(partition >= 2, cluster.leaderFor(tp) == null);
        }
        assertEquals(Set.of(0, 1, 2, 3), snapshot.partitionsForNode(BROKER.id()).stream()
            .map(PartitionInfo::partition).collect(Collectors.toSet()));
    }

    @Test
    void testDrainReopenAndDrainAgainKeepsTheCacheAndTheViewInStep() {
        ProducerMetadata metadata = producerMetadata();
        TopicPartition tail = new TopicPartition(TOPIC, 3);
        int epoch = 1;
        for (int round = 0; round < 3; round++) {
            metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 3, epoch++), round % 2 == 1, round * 2);
            assertNull(metadata.fetch().partition(tail), "round " + round);
            assertTrue(metadata.partitionMetadataIfCurrent(tail).orElseThrow().isDraining);
            assertEquals(BROKER, metadata.fetchMetadataSnapshot().leaderFor(tail));
            assertEquals(4, metadata.fetchMetadataSnapshot().partitionsForNode(BROKER.id()).size());

            metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, epoch++), round % 2 == 0, round * 2 + 1);
            assertEquals(BROKER, metadata.fetch().leaderFor(tail), "round " + round);
            assertFalse(metadata.partitionMetadataIfCurrent(tail).orElseThrow().isDraining);
            // A reopened partition is listed once, not once as listed and once as hidden.
            assertEquals(4, metadata.fetchMetadataSnapshot().partitionsForNode(BROKER.id()).size());
        }
    }

    @Test
    void testRemovedPartitionIsDroppedFromTheCache() {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 4, 5), false, 0);
        TopicPartition tail = new TopicPartition(TOPIC, 3);
        assertEquals(BROKER, metadata.fetchMetadataSnapshot().leaderFor(tail));

        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 3, 5), false, 1);

        // Unlike a draining partition, a removed one has no leader to send queued batches to.
        assertTrue(metadata.partitionMetadataIfCurrent(tail).isEmpty());
        assertNull(metadata.fetchMetadataSnapshot().leaderFor(tail));
        assertEquals(OptionalInt.empty(), metadata.fetchMetadataSnapshot().leaderEpochFor(tail));
        assertEquals(Set.of(0, 1, 2), metadata.fetchMetadataSnapshot().partitionsForNode(BROKER.id()).stream()
            .map(PartitionInfo::partition).collect(Collectors.toSet()));
    }

    @Test
    void testRemovedPartitionIsDroppedFromTheCacheByAPartialUpdate() {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 4, 5), false, 0);

        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 2, 5), true, 1);

        assertTrue(metadata.partitionMetadataIfCurrent(new TopicPartition(TOPIC, 2)).isEmpty());
        assertTrue(metadata.partitionMetadataIfCurrent(new TopicPartition(TOPIC, 3)).isEmpty());
        assertEquals(2, metadata.fetchMetadataSnapshot().partitionsForNode(BROKER.id()).size());
    }

    @Test
    void testLeaderlessDrainingPartitionHasNoLeaderInTheCache() {
        ProducerMetadata metadata = producerMetadata();
        MetadataResponse response = response(TOPIC_ID, 2, 5);
        response.data().topics().find(TOPIC).partitions().get(3).setLeaderId(-1)
            .setErrorCode(Errors.LEADER_NOT_AVAILABLE.code());

        metadata.updateWithCurrentRequestVersion(response, false, 0);

        TopicPartition leaderless = new TopicPartition(TOPIC, 3);
        assertTrue(metadata.partitionMetadataIfCurrent(leaderless).orElseThrow().isDraining);
        assertNull(metadata.fetchMetadataSnapshot().leaderFor(leaderless));
        assertEquals(BROKER, metadata.fetchMetadataSnapshot().leaderFor(new TopicPartition(TOPIC, 2)));
        assertEquals(Set.of(0, 1, 2), metadata.fetchMetadataSnapshot().partitionsForNode(BROKER.id()).stream()
            .map(PartitionInfo::partition).collect(Collectors.toSet()));
    }

    @Test
    void testPartialUpdateOfAnotherTopicKeepsDrainingPartitionsCached() {
        ProducerMetadata metadata = producerMetadata();
        metadata.add(OTHER_TOPIC, 0);
        metadata.updateWithCurrentRequestVersion(response(2, 4, 3, 3, 1), false, 0);

        MetadataResponse otherOnly = RequestTestUtils.metadataResponse(List.of(BROKER), "review-cluster", 0, List.of(
            topicMetadata(OTHER_TOPIC, OTHER_TOPIC_ID, 3, 3, 2)));
        metadata.updateWithCurrentRequestVersion(otherOnly, true, 1);

        TopicPartition tail = new TopicPartition(TOPIC, 3);
        assertTrue(metadata.partitionMetadataIfCurrent(tail).orElseThrow().isDraining);
        assertEquals(BROKER, metadata.fetchMetadataSnapshot().leaderFor(tail));
        assertNull(metadata.fetch().partition(tail));
        // Four partitions of the draining topic and three of the other topic.
        assertEquals(7, metadata.fetchMetadataSnapshot().partitionsForNode(BROKER.id()).size());
        assertEquals(5, metadata.fetch().partitionsForNode(BROKER.id()).size());
    }

    @Test
    void testConsumerMetadataListsDrainingPartitionsInItsClusterView() {
        Metadata metadata = new Metadata(0, 0, 60000, new LogContext(), new ClusterResourceListeners());
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 5), false, 0);

        // A consumer hides nothing: the view and the cache agree.
        MetadataSnapshot snapshot = metadata.fetchMetadataSnapshot();
        assertEquals(4, metadata.fetch().partitionsForNode(BROKER.id()).size());
        assertEquals(metadata.fetch().partitionsForNode(BROKER.id()), snapshot.partitionsForNode(BROKER.id()));
        for (int partition = 0; partition < 4; partition++) {
            TopicPartition tp = new TopicPartition(TOPIC, partition);
            assertEquals(BROKER, metadata.fetch().leaderFor(tp));
            assertEquals(BROKER, snapshot.leaderFor(tp));
        }
    }

    @Test
    void testConsumerLeadershipUpdateKeepsADrainingPartitionInTheClusterView() {
        Metadata metadata = new Metadata(0, 0, 60000, new LogContext(), new ClusterResourceListeners());
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 5), false, 0);
        TopicPartition drainingPartition = new TopicPartition(TOPIC, 3);
        Node newLeader = new Node(1, "localhost", 9093);

        metadata.updatePartitionLeadership(
            Map.of(drainingPartition, new Metadata.LeaderIdAndEpoch(Optional.of(1), Optional.of(6))), List.of(newLeader));

        assertEquals(newLeader, metadata.fetch().leaderFor(drainingPartition));
        assertEquals(4, metadata.fetch().partitionCountForTopic(TOPIC));
        assertTrue(metadata.partitionMetadataIfCurrent(drainingPartition).orElseThrow().isDraining);
    }

    @Test
    void testTopicIdChangeWithADrainingTailResetsEpochsAndExcludesTheTail() {
        ProducerMetadata metadata = producerMetadata();
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 20), false, 0);
        Uuid recreatedTopicId = Uuid.randomUuid();

        metadata.updateWithCurrentRequestVersion(response(recreatedTopicId, 3, 0), false, 1);

        assertEquals(recreatedTopicId, metadata.fetch().topicId(TOPIC));
        assertEquals(Set.of(0, 1, 2), partitionIds(metadata));
        assertEquals(Optional.of(0), metadata.lastSeenLeaderEpoch(new TopicPartition(TOPIC, 3)));
    }

    @Test
    void testLeaderlessDrainingPartitionIsExcludedLikeAnyOther() {
        ProducerMetadata metadata = producerMetadata();
        MetadataResponse response = response(TOPIC_ID, 2, 5);
        response.data().topics().find(TOPIC).partitions().get(3).setLeaderId(-1)
            .setErrorCode(Errors.LEADER_NOT_AVAILABLE.code());

        metadata.updateWithCurrentRequestVersion(response, false, 0);

        assertEquals(Set.of(0, 1), partitionIds(metadata));
        assertTrue(metadata.updateRequested(), "The partition error still asks for a refresh");
    }

    @Test
    void testLeaderlessActivePartitionStaysInThePartitionCount() {
        ProducerMetadata metadata = producerMetadata();
        MetadataResponse response = response(TOPIC_ID, 3, 5);
        response.data().topics().find(TOPIC).partitions().get(1).setLeaderId(-1)
            .setErrorCode(Errors.LEADER_NOT_AVAILABLE.code());

        metadata.updateWithCurrentRequestVersion(response, false, 0);

        // Keyed records hash over the three active partitions, although one of them has no leader now.
        assertEquals(3, metadata.fetch().partitionCountForTopic(TOPIC));
        assertEquals(2, metadata.fetch().availablePartitionsForTopic(TOPIC).size());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testConsumerMetadataKeepsEveryRetainedPartitionWithItsFlag(boolean partialUpdate) {
        Metadata metadata = new Metadata(0, 0, 60000, new LogContext(), new ClusterResourceListeners());
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 4, 5), false, 0);

        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 5), partialUpdate, 1);

        assertEquals(4, metadata.fetch().partitionCountForTopic(TOPIC));
        assertEquals(4, metadata.fetch().availablePartitionsForTopic(TOPIC).size());
        for (int partition = 0; partition < 4; partition++) {
            MetadataResponse.PartitionMetadata partitionMetadata =
                metadata.partitionMetadataIfCurrent(new TopicPartition(TOPIC, partition)).orElseThrow();
            assertEquals(partition >= 2, partitionMetadata.isDraining);
            assertEquals(Optional.of(0), partitionMetadata.leaderId);
        }
    }

    @Test
    void testConsumerMetadataDropsARemovedPartition() {
        Metadata metadata = new Metadata(0, 0, 60000, new LogContext(), new ClusterResourceListeners());
        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 4, 5), false, 0);
        assertEquals(4, metadata.fetch().partitionCountForTopic(TOPIC));

        metadata.updateWithCurrentRequestVersion(response(TOPIC_ID, 2, 3, 5), false, 1);

        assertEquals(3, metadata.fetch().partitionCountForTopic(TOPIC));
        assertTrue(metadata.partitionMetadataIfCurrent(new TopicPartition(TOPIC, 3)).isEmpty());
        assertTrue(metadata.partitionMetadataIfCurrent(new TopicPartition(TOPIC, 2)).orElseThrow().isDraining);
        assertNull(metadata.fetch().partition(new TopicPartition(TOPIC, 3)));
    }

    private static ProducerMetadata producerMetadata() {
        ProducerMetadata metadata = new ProducerMetadata(0, 0, 60000, 60000,
            new LogContext(), new ClusterResourceListeners());
        metadata.add(TOPIC, 0);
        return metadata;
    }

    private static Set<Integer> partitionIds(ProducerMetadata metadata) {
        return metadata.fetch().partitionsForTopic(TOPIC).stream()
            .map(partition -> partition.partition()).collect(Collectors.toSet());
    }

    private static MetadataResponse response(Uuid topicId, int activeCount, int leaderEpoch) {
        return response(topicId, activeCount, 4, leaderEpoch);
    }

    private static MetadataResponse response(Uuid topicId, int activeCount, int retainedCount, int leaderEpoch) {
        return RequestTestUtils.metadataResponse(List.of(BROKER), "review-cluster", 0, List.of(
            topicMetadata(TOPIC, topicId, activeCount, retainedCount, leaderEpoch)));
    }

    /**
     * A response that describes both topics, each with its own active and retained partition count.
     */
    private static MetadataResponse response(int activeCount, int retainedCount, int otherActiveCount,
                                             int otherRetainedCount, int leaderEpoch) {
        return RequestTestUtils.metadataResponse(List.of(BROKER), "review-cluster", 0, List.of(
            topicMetadata(TOPIC, TOPIC_ID, activeCount, retainedCount, leaderEpoch),
            topicMetadata(OTHER_TOPIC, OTHER_TOPIC_ID, otherActiveCount, otherRetainedCount, leaderEpoch)));
    }

    private static MetadataResponse.TopicMetadata topicMetadata(String topic, Uuid topicId, int activeCount,
                                                                int retainedCount, int leaderEpoch) {
        List<MetadataResponse.PartitionMetadata> partitions = IntStream.range(0, retainedCount)
            .mapToObj(partition -> new MetadataResponse.PartitionMetadata(Errors.NONE,
                new TopicPartition(topic, partition), Optional.of(0), Optional.of(leaderEpoch),
                List.of(0), List.of(0), List.of(), partition >= activeCount))
            .collect(Collectors.toList());
        return new MetadataResponse.TopicMetadata(Errors.NONE, topic, topicId, false, partitions,
            MetadataResponse.AUTHORIZED_OPERATIONS_OMITTED);
    }
}
