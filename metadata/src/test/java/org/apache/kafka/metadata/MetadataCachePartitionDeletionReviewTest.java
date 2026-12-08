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

package org.apache.kafka.metadata;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.DescribeTopicPartitionsResponseData;
import org.apache.kafka.common.message.DescribeTopicPartitionsResponseData.DescribeTopicPartitionsResponsePartition;
import org.apache.kafka.common.message.MetadataResponseData.MetadataResponsePartition;
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RegisterBrokerRecord;
import org.apache.kafka.common.metadata.RegisterBrokerRecord.BrokerEndpoint;
import org.apache.kafka.common.metadata.RegisterBrokerRecord.BrokerEndpointCollection;
import org.apache.kafka.common.metadata.RemovePartitionRecord;
import org.apache.kafka.common.metadata.RemoveTopicRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.image.TopicImage;
import org.apache.kafka.metadata.PartitionDrain.State;
import org.apache.kafka.server.common.KRaftVersion;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.kafka.metadata.MetadataCacheFixtures.updateCache;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What the broker's metadata cache tells clients about draining and removed partitions: the drain state and
 * times in DescribeTopicPartitions, and the draining flag in Metadata.
 */
class MetadataCachePartitionDeletionReviewTest {
    private static final String NAME = "cache-deletion-review";
    private static final ListenerName LISTENER = ListenerName.forSecurityProtocol(SecurityProtocol.PLAINTEXT);
    private static final int LEADER_EPOCH = 3;
    private static final int PARTITION_EPOCH = 7;
    private static final long FENCE_MS = 1_000L;
    private static final long DEADLINE_MS = 5_000L;

    private final Uuid topicId = Uuid.randomUuid();
    private final KRaftMetadataCache cache = new KRaftMetadataCache(0, () -> KRaftVersion.KRAFT_VERSION_0);

    /**
     * A topic with four partitions, of which 2 and 3 are in the write grace period of a drain.
     */
    MetadataCachePartitionDeletionReviewTest() {
        List<ApiMessage> records = new ArrayList<>();
        records.add(new RegisterBrokerRecord().setBrokerId(0).setFenced(false)
            .setEndPoints(new BrokerEndpointCollection(List.of(new BrokerEndpoint().setHost("localhost").setPort(9092)
                .setName(LISTENER.value()).setSecurityProtocol(SecurityProtocol.PLAINTEXT.id)))));
        records.add(new TopicRecord().setName(NAME).setTopicId(topicId));
        for (int id = 0; id < 4; id++) {
            records.add(new PartitionRecord().setTopicId(topicId).setPartitionId(id).setLeader(0)
                .setReplicas(List.of(0)).setIsr(List.of(0)).setLeaderEpoch(LEADER_EPOCH).setPartitionEpoch(PARTITION_EPOCH));
        }
        records.add(record(2, inGrace()));
        records.add(record(3, inGrace()));
        updateCache(cache, records);
    }

    private static PartitionDrain inGrace() {
        return new PartitionDrain(DEADLINE_MS, FENCE_MS, false, PartitionDrain.NO_CONFIRMATION, false, PartitionDrain.NO_FINAL_OFFSET);
    }

    private static PartitionDrain fenced() {
        return inGrace().fenced(FENCE_MS);
    }

    private PartitionDrainingRecord record(int partitionId, PartitionDrain drain) {
        return drain.toRecord(topicId, partitionId);
    }

    private RemovePartitionRecord remove(int partitionId, long finalOffset) {
        return new RemovePartitionRecord().setTopicId(topicId).setPartitionId(partitionId).setFinalOffset(finalOffset);
    }

    private List<MetadataResponsePartition> metadata(short version) {
        var response = cache.getTopicMetadata(Set.of(NAME), LISTENER, false, false, version);
        assertEquals(1, response.size());
        assertEquals(Errors.NONE.code(), response.get(0).errorCode());
        return response.get(0).partitions();
    }

    private boolean isDrainingInMetadata(int partitionId) {
        return metadata((short) 14).stream().filter(partition -> partition.partitionIndex() == partitionId)
            .findFirst().orElseThrow().isDraining();
    }

    private List<DescribeTopicPartitionsResponsePartition> describe() {
        return cache.describeTopicResponse(List.of(NAME).iterator(), LISTENER, ignored -> 0, 100, false)
            .topics().find(NAME).partitions();
    }

    private DescribeTopicPartitionsResponsePartition describe(int partitionId) {
        return describe().stream().filter(partition -> partition.partitionIndex() == partitionId).findFirst().orElseThrow();
    }

    private void assertDescribed(int partitionId, State state, long writeFenceMs, long deadlineMs) {
        DescribeTopicPartitionsResponsePartition partition = describe(partitionId);
        assertEquals(state.id(), partition.drainState(), "DrainState of partition " + partitionId);
        assertEquals(writeFenceMs, partition.drainWriteFenceMs(), "DrainWriteFenceMs of partition " + partitionId);
        assertEquals(deadlineMs, partition.drainDeadlineMs(), "DrainDeadlineMs of partition " + partitionId);
    }

    // ---- Metadata

    @ParameterizedTest
    @ValueSource(shorts = {0, 9, 13})
    void testLegacyConsumerMetadataRetainsReadableDrainingPartitions(short version) {
        // Metadata requests have no producer/consumer selector. A subscribing legacy consumer
        // needs the retained tail in this response to keep its assignment and drain the data.
        List<MetadataResponsePartition> partitions = metadata(version);
        assertEquals(Set.of(0, 1, 2, 3), partitions.stream()
            .map(MetadataResponsePartition::partitionIndex).collect(Collectors.toSet()),
            "Readable draining partitions must remain discoverable to legacy consumers until removal");
        assertTrue(partitions.stream().noneMatch(MetadataResponsePartition::isDraining),
            "A version without IsDraining must not carry the flag");
    }

    @Test
    void testMetadataWithoutARequestVersionReportsEveryRetainedPartitionUnflagged() {
        var response = cache.getTopicMetadata(Set.of(NAME), LISTENER, false, false);
        assertEquals(4, response.get(0).partitions().size());
        assertTrue(response.get(0).partitions().stream().noneMatch(MetadataResponsePartition::isDraining));
    }

    @Test
    void testModernMetadataFlagsDrainingPartitionsDuringTheGracePeriod() {
        // The flag is set from the first record of the drain, so that producers leave before the fence.
        assertEquals(Set.of(2, 3), metadata((short) 14).stream().filter(MetadataResponsePartition::isDraining)
            .map(MetadataResponsePartition::partitionIndex).collect(Collectors.toSet()));
        assertEquals(4, metadata((short) 14).size());
    }

    @Test
    void testModernMetadataFlagsEveryStepOfTheDrain() {
        updateCache(cache, List.of(record(3, fenced())));
        assertTrue(isDrainingInMetadata(3));
        updateCache(cache, List.of(record(3, fenced().confirmed(PARTITION_EPOCH))));
        assertTrue(isDrainingInMetadata(3));
        updateCache(cache, List.of(record(3, fenced().confirmed(PARTITION_EPOCH).seal())));
        assertTrue(isDrainingInMetadata(3));
        updateCache(cache, List.of(record(3, fenced().confirmed(PARTITION_EPOCH).seal().withFinalOffset(10L))));
        assertTrue(isDrainingInMetadata(3));
        assertFalse(isDrainingInMetadata(1));
        assertEquals(4, metadata((short) 14).size());
    }

    @Test
    void testModernMetadataDistinguishesCancellationFromPhysicalRemoval() {
        updateCache(cache, List.of(PartitionDrain.cancellation(topicId, 2), remove(3, 42L)));

        List<MetadataResponsePartition> after = metadata((short) 14);
        assertEquals(Set.of(0, 1, 2), after.stream().map(MetadataResponsePartition::partitionIndex).collect(Collectors.toSet()));
        assertTrue(after.stream().noneMatch(MetadataResponsePartition::isDraining));
        TopicImage topic = cache.currentImage().topics().getTopic(topicId);
        assertEquals(Map.of(3, new RemovedPartition(42L, LEADER_EPOCH)), topic.removedPartitions());
        assertTrue(topic.isPartitionRemoved(3));
        assertFalse(topic.isPartitionRemoved(2));
    }

    @Test
    void testRemovedPartitionDisappearsFromEveryMetadataVersion() {
        updateCache(cache, List.of(remove(3, 0L)));
        for (short version : new short[] {0, 9, 13, 14}) {
            assertEquals(Set.of(0, 1, 2), metadata(version).stream()
                .map(MetadataResponsePartition::partitionIndex).collect(Collectors.toSet()));
        }
    }

    @Test
    void testRecreatedPartitionIsReportedAsActive() {
        updateCache(cache, List.of(remove(3, 42L)));
        updateCache(cache, List.of(new PartitionRecord().setTopicId(topicId).setPartitionId(3).setLeader(0)
            .setReplicas(List.of(0)).setIsr(List.of(0)).setLeaderEpoch(LEADER_EPOCH + 1)
            .setStartLeaderEpoch(LEADER_EPOCH + 1).setStartOffset(42L)));
        MetadataResponsePartition recreated = metadata((short) 14).stream()
            .filter(partition -> partition.partitionIndex() == 3).findFirst().orElseThrow();
        assertFalse(recreated.isDraining());
        assertEquals(LEADER_EPOCH + 1, recreated.leaderEpoch());
        assertDescribed(3, State.NOT_DRAINING, -1L, -1L);
        assertFalse(cache.currentImage().topics().getTopic(topicId).isPartitionRemoved(3));
    }

    @Test
    void testDeletedTopicLeavesNoDrainBehind() {
        updateCache(cache, List.of(new RemoveTopicRecord().setTopicId(topicId)));
        assertTrue(cache.getTopicMetadata(Set.of(NAME), LISTENER, false, false, (short) 14).isEmpty());
        assertNull(cache.currentImage().topics().getTopic(topicId));
    }

    // ---- removed partition IDs

    @Test
    void testExistingAndDrainingPartitionsAreNotRemoved() {
        for (int partitionId = 0; partitionId < 4; partitionId++) {
            assertFalse(cache.isPartitionRemoved(NAME, partitionId), "partition " + partitionId);
            assertTrue(cache.getLeaderAndIsr(NAME, partitionId).isPresent());
        }
        updateCache(cache, List.of(record(3, fenced()), record(2, fenced().confirmed(PARTITION_EPOCH).seal())));
        assertFalse(cache.isPartitionRemoved(NAME, 2));
        assertFalse(cache.isPartitionRemoved(NAME, 3));
    }

    @Test
    void testRemovedPartitionIsListedAsRemovedAndNoLongerExists() {
        updateCache(cache, List.of(remove(3, 42L)));

        assertTrue(cache.isPartitionRemoved(NAME, 3));
        assertTrue(cache.getLeaderAndIsr(NAME, 3).isEmpty());
        // The other partitions are unaffected, whether they are active or draining.
        assertFalse(cache.isPartitionRemoved(NAME, 2));
        assertFalse(cache.isPartitionRemoved(NAME, 0));
    }

    @Test
    void testRemovedPartitionWithFinalOffsetZeroIsListedAsRemoved() {
        updateCache(cache, List.of(remove(3, 0L)));
        assertTrue(cache.isPartitionRemoved(NAME, 3));
    }

    @Test
    void testIdThatTheTopicNeverHadIsNotRemoved() {
        updateCache(cache, List.of(remove(3, 42L)));
        // An ID above every existing and removed ID was never allocated: it is unknown, not removed.
        assertFalse(cache.isPartitionRemoved(NAME, 4));
        assertFalse(cache.isPartitionRemoved(NAME, 100));
        assertFalse(cache.isPartitionRemoved(NAME, -1));
        assertTrue(cache.getLeaderAndIsr(NAME, 4).isEmpty());
    }

    @Test
    void testEveryRemovedIdOfATopicIsListed() {
        updateCache(cache, List.of(remove(3, 42L), remove(2, 7L)));
        assertTrue(cache.isPartitionRemoved(NAME, 3));
        assertTrue(cache.isPartitionRemoved(NAME, 2));
        assertFalse(cache.isPartitionRemoved(NAME, 1));
    }

    @Test
    void testRecreatedPartitionIsNoLongerListedAsRemoved() {
        updateCache(cache, List.of(remove(3, 42L)));
        updateCache(cache, List.of(new PartitionRecord().setTopicId(topicId).setPartitionId(3).setLeader(0)
            .setReplicas(List.of(0)).setIsr(List.of(0)).setLeaderEpoch(LEADER_EPOCH + 1)
            .setStartLeaderEpoch(LEADER_EPOCH + 1).setStartOffset(42L)));

        assertFalse(cache.isPartitionRemoved(NAME, 3));
        assertTrue(cache.getLeaderAndIsr(NAME, 3).isPresent());

        // Removed again: listed again, with the new final offset in the image.
        updateCache(cache, List.of(remove(3, 99L)));
        assertTrue(cache.isPartitionRemoved(NAME, 3));
        assertEquals(99L, cache.currentImage().topics().getTopic(topicId).removedPartitions().get(3).finalOffset());
    }

    @Test
    void testUnknownAndDeletedTopicsHaveNoRemovedPartitions() {
        assertFalse(cache.isPartitionRemoved("no-such-topic", 0));
        updateCache(cache, List.of(remove(3, 42L)));
        updateCache(cache, List.of(new RemoveTopicRecord().setTopicId(topicId)));
        assertFalse(cache.isPartitionRemoved(NAME, 3));
    }

    @Test
    void testTopicCreatedAgainUnderTheSameNameStartsWithoutRemovedPartitions() {
        updateCache(cache, List.of(remove(3, 42L)));
        Uuid newTopicId = Uuid.randomUuid();
        updateCache(cache, List.of(
            new RemoveTopicRecord().setTopicId(topicId),
            new TopicRecord().setName(NAME).setTopicId(newTopicId),
            new PartitionRecord().setTopicId(newTopicId).setPartitionId(0).setLeader(0)
                .setReplicas(List.of(0)).setIsr(List.of(0))));

        assertFalse(cache.isPartitionRemoved(NAME, 3));
        assertTrue(cache.getLeaderAndIsr(NAME, 0).isPresent());
    }

    @Test
    void testMetadataCacheDefaultListsNoRemovedPartitions() {
        // Caches that do not track removals treat every missing ID as unknown.
        MetadataCache other = org.mockito.Mockito.mock(MetadataCache.class, org.mockito.Mockito.CALLS_REAL_METHODS);
        assertFalse(other.isPartitionRemoved(NAME, 3));
    }

    // ---- DescribeTopicPartitions

    @Test
    void testDescribeReportsActivePartitionsAsNotDraining() {
        assertDescribed(0, State.NOT_DRAINING, -1L, -1L);
        assertDescribed(1, State.NOT_DRAINING, -1L, -1L);
    }

    @Test
    void testDescribeReportsTheWriteGracePeriod() {
        assertDescribed(2, State.WRITE_GRACE, FENCE_MS, DEADLINE_MS);
        assertDescribed(3, State.WRITE_GRACE, FENCE_MS, DEADLINE_MS);
    }

    @Test
    void testDescribeReportsFencedWrites() {
        updateCache(cache, List.of(record(3, fenced())));
        assertDescribed(3, State.WRITES_FENCED, FENCE_MS, DEADLINE_MS);
        // Partition 2 has not been fenced by this record.
        assertDescribed(2, State.WRITE_GRACE, FENCE_MS, DEADLINE_MS);
    }

    @Test
    void testDescribeReportsTheTimesOfAFenceThatWasRecordedLate() {
        updateCache(cache, List.of(record(3, inGrace().fenced(FENCE_MS + 300))));
        assertDescribed(3, State.WRITES_FENCED, FENCE_MS + 300, DEADLINE_MS + 300);
    }

    @Test
    void testDescribeReportsAConfirmationAtTheCurrentPartitionEpoch() {
        updateCache(cache, List.of(record(3, fenced().confirmed(PARTITION_EPOCH))));
        assertDescribed(3, State.CONFIRMED, FENCE_MS, DEADLINE_MS);
    }

    @Test
    void testDescribeIgnoresAConfirmationMadeAtAnEarlierPartitionEpoch() {
        updateCache(cache, List.of(record(3, fenced().confirmed(PARTITION_EPOCH))));
        // An ISR change bumps the partition epoch: the confirmation no longer applies, without a new drain record.
        updateCache(cache, List.of(new PartitionChangeRecord().setTopicId(topicId).setPartitionId(3).setIsr(List.of(0))));
        assertEquals(PARTITION_EPOCH + 1, cache.currentImage().topics().getTopic(topicId).partitions().get(3).partitionEpoch);
        assertDescribed(3, State.WRITES_FENCED, FENCE_MS, DEADLINE_MS);

        // The leader renews the confirmation at the new epoch.
        updateCache(cache, List.of(record(3, fenced().confirmed(PARTITION_EPOCH + 1))));
        assertDescribed(3, State.CONFIRMED, FENCE_MS, DEADLINE_MS);
    }

    @Test
    void testDescribeReportsASealedPartitionBeforeAndAfterItsFinalOffset() {
        updateCache(cache, List.of(record(3, fenced().confirmed(PARTITION_EPOCH).seal())));
        assertDescribed(3, State.SEALED, FENCE_MS, DEADLINE_MS);
        updateCache(cache, List.of(record(3, fenced().confirmed(PARTITION_EPOCH).seal().withFinalOffset(99L))));
        assertDescribed(3, State.READY_FOR_REMOVAL, FENCE_MS, DEADLINE_MS);
    }

    @Test
    void testASealedPartitionStaysSealedAcrossAPartitionEpochChange() {
        updateCache(cache, List.of(record(3, fenced().confirmed(PARTITION_EPOCH).seal())));
        updateCache(cache, List.of(new PartitionChangeRecord().setTopicId(topicId).setPartitionId(3).setIsr(List.of(0))));
        assertDescribed(3, State.SEALED, FENCE_MS, DEADLINE_MS);
    }

    @Test
    void testDescribeReportsDifferentStepsWithinOneTopic() {
        updateCache(cache, List.of(
            record(1, inGrace()),
            record(2, fenced().confirmed(PARTITION_EPOCH)),
            record(3, fenced().confirmed(PARTITION_EPOCH).seal())));
        assertEquals(List.of(State.NOT_DRAINING.id(), State.WRITE_GRACE.id(), State.CONFIRMED.id(), State.SEALED.id()),
            describe().stream().map(DescribeTopicPartitionsResponsePartition::drainState).toList());
    }

    @Test
    void testDescribeAfterCancellationReportsNotDraining() {
        updateCache(cache, List.of(record(3, fenced().confirmed(PARTITION_EPOCH).seal())));
        updateCache(cache, List.of(PartitionDrain.cancellation(topicId, 3)));
        assertDescribed(3, State.NOT_DRAINING, -1L, -1L);
        // The partition that was not reopened keeps draining.
        assertDescribed(2, State.WRITE_GRACE, FENCE_MS, DEADLINE_MS);
    }

    @Test
    void testDescribeReportsSaturatedTimes() {
        updateCache(cache, List.of(record(3, PartitionDrain.start(1L, Long.MAX_VALUE, Long.MAX_VALUE))));
        assertDescribed(3, State.WRITE_GRACE, Long.MAX_VALUE, Long.MAX_VALUE);
    }

    @Test
    void testDescribePaginationKeepsRetainedDrainingTailAfterPartialRemoval() {
        updateCache(cache, List.of(remove(3, 0L)));
        var first = cache.describeTopicResponse(List.of(NAME).iterator(), LISTENER, ignored -> 1, 1, false);
        var firstPartition = first.topics().find(NAME).partitions().get(0);
        assertEquals(1, firstPartition.partitionIndex());
        assertEquals(State.NOT_DRAINING.id(), firstPartition.drainState());
        assertEquals(2, first.nextCursor().partitionIndex());

        var last = cache.describeTopicResponse(List.of(NAME).iterator(), LISTENER,
            ignored -> first.nextCursor().partitionIndex(), 1, false);
        var lastPartition = last.topics().find(NAME).partitions().get(0);
        assertEquals(2, lastPartition.partitionIndex());
        assertEquals(State.WRITE_GRACE.id(), lastPartition.drainState());
        assertEquals(FENCE_MS, lastPartition.drainWriteFenceMs());
        assertEquals(DEADLINE_MS, lastPartition.drainDeadlineMs());
        assertNull(last.nextCursor());
    }

    @Test
    void testDescribePaginationPreservesDrainStateOnEveryPage() {
        updateCache(cache, List.of(record(3, fenced().confirmed(PARTITION_EPOCH).seal())));
        List<Byte> states = new ArrayList<>();
        int start = 0;
        while (start >= 0) {
            int from = start;
            var page = cache.describeTopicResponse(List.of(NAME).iterator(), LISTENER, ignored -> from, 1, false);
            page.topics().find(NAME).partitions().forEach(partition -> states.add(partition.drainState()));
            start = page.nextCursor() == null ? -1 : page.nextCursor().partitionIndex();
        }
        assertEquals(List.of(State.NOT_DRAINING.id(), State.NOT_DRAINING.id(), State.WRITE_GRACE.id(), State.SEALED.id()), states);
    }

    @Test
    void testDrainFieldsAreOnlySerializedFromVersionOne() {
        updateCache(cache, List.of(record(3, fenced().confirmed(PARTITION_EPOCH).seal())));
        DescribeTopicPartitionsResponseData response =
            cache.describeTopicResponse(List.of(NAME).iterator(), LISTENER, ignored -> 0, 100, false);

        DescribeTopicPartitionsResponseData versionOne = new DescribeTopicPartitionsResponseData(
            new ByteBufferAccessor(MessageUtil.toByteBufferAccessor(response, (short) 1).buffer()), (short) 1);
        DescribeTopicPartitionsResponsePartition sealed = versionOne.topics().find(NAME).partitions().stream()
            .filter(partition -> partition.partitionIndex() == 3).findFirst().orElseThrow();
        assertEquals(State.SEALED.id(), sealed.drainState());
        assertEquals(FENCE_MS, sealed.drainWriteFenceMs());
        assertEquals(DEADLINE_MS, sealed.drainDeadlineMs());

        // The fields are ignorable: a version 0 client gets the partition without them.
        DescribeTopicPartitionsResponseData versionZero = new DescribeTopicPartitionsResponseData(
            new ByteBufferAccessor(MessageUtil.toByteBufferAccessor(response, (short) 0).buffer()), (short) 0);
        DescribeTopicPartitionsResponsePartition legacy = versionZero.topics().find(NAME).partitions().stream()
            .filter(partition -> partition.partitionIndex() == 3).findFirst().orElseThrow();
        assertEquals(3, legacy.partitionIndex());
        assertEquals(State.NOT_DRAINING.id(), legacy.drainState());
        assertEquals(-1L, legacy.drainWriteFenceMs());
        assertEquals(-1L, legacy.drainDeadlineMs());
    }
}
