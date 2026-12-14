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

package org.apache.kafka.image;

import org.apache.kafka.common.DirectoryId;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RemovePartitionRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.image.LocalReplicaChanges.WriteState;
import org.apache.kafka.metadata.LeaderRecoveryState;
import org.apache.kafka.metadata.PartitionDrain;
import org.apache.kafka.metadata.PartitionDrain.State;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.RemovedPartition;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TopicDeltaTest {

    private static final Uuid TOPIC_ID = Uuid.randomUuid();
    private static final String TOPIC_NAME = "test-topic";

    private static final PartitionDrain GRACE =
        new PartitionDrain(2000L, 1000L, false, PartitionDrain.NO_CONFIRMATION, false, PartitionDrain.NO_FINAL_OFFSET);
    private static final PartitionDrain FENCED = GRACE.fenced(1000L);
    private static final PartitionDrain CONFIRMED = FENCED.confirmed(0);
    private static final PartitionDrain SEALED = CONFIRMED.seal();
    private static final PartitionDrain READY = SEALED.withFinalOffset(77L);

    private static TopicImage createTopicImage(int numPartitions, int... replicas) {
        Map<Integer, PartitionRegistration> partitions = new HashMap<>();
        Uuid[] directories = new Uuid[replicas.length];
        for (int i = 0; i < directories.length; i++) {
            directories[i] = DirectoryId.random();
        }
        for (int i = 0; i < numPartitions; i++) {
            partitions.put(i, new PartitionRegistration.Builder().
                setReplicas(replicas).
                setDirectories(directories).
                setIsr(replicas).
                setLeader(replicas[0]).
                setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
                setLeaderEpoch(0).
                setPartitionEpoch(0).
                build());
        }
        return new TopicImage(TOPIC_NAME, TOPIC_ID, partitions);
    }

    private static PartitionDrainingRecord drain(int partitionId, PartitionDrain drain) {
        return drain.toRecord(TOPIC_ID, partitionId);
    }

    private static PartitionDrainingRecord cancel(int partitionId) {
        return PartitionDrain.cancellation(TOPIC_ID, partitionId);
    }

    private static RemovePartitionRecord remove(int partitionId, long finalOffset) {
        return new RemovePartitionRecord().setTopicId(TOPIC_ID).setPartitionId(partitionId).setFinalOffset(finalOffset);
    }

    private static PartitionRecord recreated(int partitionId, int startLeaderEpoch, long startOffset, int... replicas) {
        List<Integer> replicaList = Arrays.stream(replicas).boxed().toList();
        return new PartitionRecord().setTopicId(TOPIC_ID).setPartitionId(partitionId)
            .setReplicas(replicaList).setIsr(replicaList).setLeader(replicas[0])
            .setLeaderEpoch(startLeaderEpoch).setPartitionEpoch(0)
            .setStartLeaderEpoch(startLeaderEpoch).setStartOffset(startOffset);
    }

    /**
     * The image that results from replaying the records on top of the given image, each as its own delta.
     */
    private static TopicImage applyEach(TopicImage image, PartitionDrainingRecord... records) {
        for (PartitionDrainingRecord record : records) {
            TopicDelta delta = new TopicDelta(image);
            delta.replay(record);
            image = delta.apply();
        }
        return image;
    }

    private static TopicPartition tp(int partitionId) {
        return new TopicPartition(TOPIC_NAME, partitionId);
    }

    // ---- TopicImage

    @Test
    public void testTopicImageWithoutDrainsOrRemovals() {
        TopicImage image = createTopicImage(3, 0, 1);
        assertTrue(image.drains().isEmpty());
        assertTrue(image.drainingPartitions().isEmpty());
        assertTrue(image.removedPartitions().isEmpty());
        assertEquals(3, image.activePartitionCount());
        assertEquals(State.NOT_DRAINING, image.drainState(0));
        assertFalse(image.isDrainConfirmed(0));
        assertFalse(image.isPartitionRemoved(0));
        assertFalse(image.isPartitionRemoved(3));
        assertEquals(image, new TopicImage(TOPIC_NAME, TOPIC_ID, image.partitions(), Map.of()));
        assertEquals(image, new TopicImage(TOPIC_NAME, TOPIC_ID, image.partitions(), Map.of(), Map.of()));
    }

    @Test
    public void testTopicImageKeepsOnlyDrainsOfRetainedPartitions() {
        TopicImage base = createTopicImage(3, 0, 1);
        TopicImage image = new TopicImage(TOPIC_NAME, TOPIC_ID, base.partitions(), Map.of(2, FENCED, 5, FENCED));
        assertEquals(Map.of(2, FENCED), image.drains());
        assertEquals(Set.of(2), image.drainingPartitions());
        assertEquals(2, image.activePartitionCount());
    }

    @Test
    public void testTopicImageListsOnlyAbsentIdsAsRemoved() {
        TopicImage base = createTopicImage(3, 0, 1);
        TopicImage image = new TopicImage(TOPIC_NAME, TOPIC_ID, base.partitions(), Map.of(),
            Map.of(2, new RemovedPartition(10L, 1), 3, new RemovedPartition(20L, 2)));
        assertEquals(Map.of(3, new RemovedPartition(20L, 2)), image.removedPartitions());
        assertTrue(image.isPartitionRemoved(3));
        assertFalse(image.isPartitionRemoved(2));
        assertFalse(image.isPartitionRemoved(4));
    }

    @Test
    public void testTopicImageCopiesItsDrainAndRemovalMaps() {
        TopicImage base = createTopicImage(3, 0, 1);
        Map<Integer, PartitionDrain> drains = new HashMap<>(Map.of(2, FENCED));
        Map<Integer, RemovedPartition> removed = new HashMap<>(Map.of(3, new RemovedPartition(20L, 2)));
        TopicImage image = new TopicImage(TOPIC_NAME, TOPIC_ID, base.partitions(), drains, removed);
        drains.clear();
        removed.clear();
        assertEquals(Map.of(2, FENCED), image.drains());
        assertEquals(Map.of(3, new RemovedPartition(20L, 2)), image.removedPartitions());
        assertThrows(UnsupportedOperationException.class, () -> image.drains().clear());
        assertThrows(UnsupportedOperationException.class, () -> image.drainingPartitions().clear());
        assertThrows(UnsupportedOperationException.class, () -> image.removedPartitions().clear());
    }

    static Stream<Arguments> drainStates() {
        return Stream.of(
            Arguments.of(GRACE, State.WRITE_GRACE),
            Arguments.of(FENCED, State.WRITES_FENCED),
            Arguments.of(CONFIRMED, State.CONFIRMED),
            Arguments.of(FENCED.confirmed(5), State.WRITES_FENCED),
            Arguments.of(SEALED, State.SEALED),
            Arguments.of(FENCED.confirmed(5).seal(), State.SEALED),
            Arguments.of(READY, State.READY_FOR_REMOVAL));
    }

    @ParameterizedTest
    @MethodSource("drainStates")
    public void testDrainStateOfEachStep(PartitionDrain drain, State expected) {
        TopicImage base = createTopicImage(3, 0, 1);
        TopicImage image = new TopicImage(TOPIC_NAME, TOPIC_ID, base.partitions(), Map.of(2, drain));
        assertEquals(expected, image.drainState(2));
        assertEquals(expected == State.CONFIRMED || drain.sealed() && drain.isConfirmedAt(0), image.isDrainConfirmed(2));
        // The other partitions, and IDs that the topic does not have, are not draining.
        assertEquals(State.NOT_DRAINING, image.drainState(1));
        assertEquals(State.NOT_DRAINING, image.drainState(9));
        assertFalse(image.isDrainConfirmed(1));
        assertFalse(image.isDrainConfirmed(9));
    }

    // ---- drain records

    @ParameterizedTest
    @MethodSource("drainStates")
    public void testDrainRecordSetsTheDrainState(PartitionDrain drain, State expected) {
        TopicImage image = createTopicImage(3, 0, 1);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(drain(2, drain));

        assertEquals(Map.of(2, drain), delta.drainChanges());
        assertEquals(Set.of(2), delta.drainingPartitions());
        assertTrue(delta.resumedPartitions().isEmpty());
        assertTrue(delta.removedPartitions().isEmpty());
        TopicImage applied = delta.apply();
        assertEquals(Map.of(2, drain), applied.drains());
        assertEquals(expected, applied.drainState(2));
        // A drain record changes no registration.
        assertEquals(image.partitions(), applied.partitions());
        assertEquals(2, applied.activePartitionCount());
    }

    @Test
    public void testEachDrainRecordReplacesTheWholeDrainState() {
        TopicImage image = createTopicImage(3, 0, 1);
        assertEquals(State.WRITE_GRACE, applyEach(image, drain(2, GRACE)).drainState(2));
        assertEquals(State.WRITES_FENCED, applyEach(image, drain(2, GRACE), drain(2, FENCED)).drainState(2));
        assertEquals(State.CONFIRMED, applyEach(image, drain(2, GRACE), drain(2, FENCED), drain(2, CONFIRMED)).drainState(2));
        assertEquals(State.SEALED,
            applyEach(image, drain(2, GRACE), drain(2, FENCED), drain(2, CONFIRMED), drain(2, SEALED)).drainState(2));
        TopicImage ready = applyEach(image, drain(2, GRACE), drain(2, FENCED), drain(2, CONFIRMED), drain(2, SEALED), drain(2, READY));
        assertEquals(State.READY_FOR_REMOVAL, ready.drainState(2));
        assertEquals(Map.of(2, READY), ready.drains());

        // The same records as one delta leave the same image.
        TopicDelta coalesced = new TopicDelta(image);
        for (PartitionDrain drain : List.of(GRACE, FENCED, CONFIRMED, SEALED, READY)) {
            coalesced.replay(drain(2, drain));
        }
        assertEquals(ready, coalesced.apply());
        assertEquals(Map.of(2, READY), coalesced.drainChanges());
    }

    @Test
    public void testALaterRecordDoesNotMergeWithAnEarlierOne() {
        // A record without a confirmation replaces a confirmed state: nothing is carried over from the old one.
        TopicImage confirmed = applyEach(createTopicImage(3, 0, 1), drain(2, CONFIRMED));
        TopicImage replaced = applyEach(confirmed, drain(2, new PartitionDrain(9000L, 8000L, false,
            PartitionDrain.NO_CONFIRMATION, false, PartitionDrain.NO_FINAL_OFFSET)));
        assertEquals(State.WRITE_GRACE, replaced.drainState(2));
        assertEquals(9000L, replaced.drains().get(2).deadlineMs());
        assertEquals(8000L, replaced.drains().get(2).writeFenceMs());
        assertFalse(replaced.isDrainConfirmed(2));
    }

    @Test
    public void testDrainStateSurvivesUnrelatedDeltas() {
        TopicImage draining = applyEach(createTopicImage(3, 0, 1), drain(1, GRACE), drain(2, SEALED));
        TopicDelta unrelated = new TopicDelta(draining);
        unrelated.replay(new PartitionChangeRecord().setTopicId(TOPIC_ID).setPartitionId(0).setLeader(1));
        TopicImage applied = unrelated.apply();
        assertEquals(draining.drains(), applied.drains());
        assertTrue(unrelated.drainChanges().isEmpty());

        // An empty delta as well.
        assertEquals(draining, new TopicDelta(draining).apply());
    }

    @Test
    public void testDrainsOfDifferentPartitionsAreIndependent() {
        TopicImage image = applyEach(createTopicImage(4, 0, 1), drain(1, GRACE), drain(2, CONFIRMED), drain(3, READY));
        assertEquals(Map.of(1, GRACE, 2, CONFIRMED, 3, READY), image.drains());
        assertEquals(1, image.activePartitionCount());
        TopicImage advanced = applyEach(image, drain(1, FENCED));
        assertEquals(Map.of(1, FENCED, 2, CONFIRMED, 3, READY), advanced.drains());
    }

    @Test
    public void testConfirmationFollowsThePartitionEpoch() {
        TopicImage confirmed = applyEach(createTopicImage(3, 0, 1), drain(2, GRACE), drain(2, FENCED), drain(2, CONFIRMED));
        assertTrue(confirmed.isDrainConfirmed(2));
        assertEquals(State.CONFIRMED, confirmed.drainState(2));

        // It stops applying when the partition epoch changes, without needing a new drain record.
        TopicDelta changing = new TopicDelta(confirmed);
        changing.replay(new PartitionChangeRecord().setTopicId(TOPIC_ID).setPartitionId(2).setIsr(List.of(0)));
        TopicImage changed = changing.apply();
        assertEquals(1, changed.partitions().get(2).partitionEpoch);
        assertFalse(changed.isDrainConfirmed(2));
        assertEquals(State.WRITES_FENCED, changed.drainState(2));
        // The recorded epoch is still there; it just no longer matches.
        assertEquals(0, changed.drains().get(2).confirmedPartitionEpoch());

        // A confirmation at the new epoch applies again.
        TopicImage renewed = applyEach(changed, drain(2, FENCED.confirmed(1)));
        assertTrue(renewed.isDrainConfirmed(2));
        assertEquals(State.CONFIRMED, renewed.drainState(2));
    }

    @Test
    public void testConfirmationAndEpochChangeInOneDelta() {
        TopicImage fenced = applyEach(createTopicImage(3, 0, 1), drain(2, FENCED));
        TopicDelta delta = new TopicDelta(fenced);
        delta.replay(drain(2, CONFIRMED));
        delta.replay(new PartitionChangeRecord().setTopicId(TOPIC_ID).setPartitionId(2).setLeader(1));
        assertEquals(State.WRITES_FENCED, delta.apply().drainState(2));

        TopicDelta reversed = new TopicDelta(fenced);
        reversed.replay(new PartitionChangeRecord().setTopicId(TOPIC_ID).setPartitionId(2).setLeader(1));
        reversed.replay(drain(2, FENCED.confirmed(1)));
        assertEquals(State.CONFIRMED, reversed.apply().drainState(2));
    }

    // ---- cancellation

    @ParameterizedTest
    @MethodSource("drainStates")
    public void testCancellationEndsTheDrainFromEveryStep(PartitionDrain drain, State ignored) {
        TopicImage image = createTopicImage(3, 0, 1);
        TopicImage draining = applyEach(image, drain(2, drain));
        TopicDelta resumed = new TopicDelta(draining);
        resumed.replay(cancel(2));

        assertEquals(Set.of(2), resumed.resumedPartitions());
        assertTrue(resumed.drainChanges().isEmpty());
        TopicImage applied = resumed.apply();
        assertTrue(applied.drains().isEmpty());
        assertEquals(State.NOT_DRAINING, applied.drainState(2));
        assertEquals(3, applied.activePartitionCount());
        // The partition keeps its registration: nothing of it was removed.
        assertEquals(image.partitions(), applied.partitions());
        assertTrue(applied.removedPartitions().isEmpty());
    }

    @Test
    public void testCancellationOfOnePartitionLeavesTheOthersDraining() {
        TopicImage draining = applyEach(createTopicImage(4, 0, 1), drain(2, SEALED), drain(3, SEALED));
        TopicImage applied = applyEach(draining, cancel(2));
        assertEquals(Map.of(3, SEALED), applied.drains());
    }

    @Test
    public void testDrainAndCancellationInOneDelta() {
        TopicImage image = createTopicImage(3, 0, 1);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(drain(2, FENCED));
        delta.replay(cancel(2));
        assertEquals(Set.of(2), delta.resumedPartitions());
        assertTrue(delta.drainChanges().isEmpty());
        assertEquals(image, delta.apply());
    }

    @Test
    public void testCancellationAndNewDrainInOneDelta() {
        TopicImage draining = applyEach(createTopicImage(3, 0, 1), drain(2, SEALED));
        TopicDelta delta = new TopicDelta(draining);
        delta.replay(cancel(2));
        delta.replay(drain(2, GRACE));
        assertTrue(delta.resumedPartitions().isEmpty());
        assertEquals(Map.of(2, GRACE), delta.drainChanges());
        // The new drain starts from an empty state: no fence, no seal.
        assertEquals(State.WRITE_GRACE, delta.apply().drainState(2));
    }

    @Test
    public void testCancellationOfAPartitionThatIsNotDraining() {
        TopicImage image = createTopicImage(3, 0, 1);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(cancel(1));
        assertEquals(image, delta.apply());
    }

    // ---- removal

    @Test
    public void testRemovalDropsThePartitionAndRecordsWhereItEnded() {
        TopicImage image = applyEach(createTopicImage(4, 0, 1, 2), drain(3, READY));
        PartitionRegistration before = image.partitions().get(3);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(remove(3, 77L));

        assertEquals(Set.of(3), delta.removedPartitions());
        assertEquals(before, delta.partitionBeforeRemoval(3));
        assertEquals(77L, delta.removedPartitionFinalOffset(3));
        assertTrue(delta.drainChanges().isEmpty());
        assertTrue(delta.recreatedPartitions().isEmpty());

        TopicImage applied = delta.apply();
        assertEquals(Set.of(0, 1, 2), applied.partitions().keySet());
        assertTrue(applied.drains().isEmpty());
        assertEquals(Map.of(3, new RemovedPartition(77L, 0)), applied.removedPartitions());
        assertTrue(applied.isPartitionRemoved(3));
        assertEquals(State.NOT_DRAINING, applied.drainState(3));
    }

    @Test
    public void testRemovalRecordsTheLeaderEpochAtTheTimeOfRemoval() {
        TopicImage image = createTopicImage(3, 0, 1);
        // The leader changes twice before the removal, once in an earlier delta and once in the same delta.
        TopicDelta first = new TopicDelta(image);
        first.replay(new PartitionChangeRecord().setTopicId(TOPIC_ID).setPartitionId(2).setLeader(1));
        TopicDelta second = new TopicDelta(first.apply());
        second.replay(new PartitionChangeRecord().setTopicId(TOPIC_ID).setPartitionId(2).setLeader(0));
        second.replay(remove(2, 500L));

        assertEquals(Map.of(2, new RemovedPartition(500L, 2)), second.apply().removedPartitions());
        assertEquals(2, second.partitionBeforeRemoval(2).leaderEpoch);
        assertEquals(0, second.partitionBeforeRemoval(2).leader);
    }

    @Test
    public void testRemovalOfAWholeTailInOneDelta() {
        TopicImage image = applyEach(createTopicImage(5, 0, 1), drain(2, READY), drain(3, READY), drain(4, READY));
        TopicDelta delta = new TopicDelta(image);
        delta.replay(remove(4, 40L));
        delta.replay(remove(3, 30L));
        delta.replay(remove(2, 20L));
        TopicImage applied = delta.apply();
        assertEquals(Set.of(0, 1), applied.partitions().keySet());
        assertEquals(Map.of(
            2, new RemovedPartition(20L, 0),
            3, new RemovedPartition(30L, 0),
            4, new RemovedPartition(40L, 0)), applied.removedPartitions());
        assertEquals(2, applied.activePartitionCount());
    }

    @Test
    public void testRemovedEntriesAccumulateAcrossDeltas() {
        TopicImage image = createTopicImage(4, 0, 1);
        TopicDelta first = new TopicDelta(image);
        first.replay(remove(3, 30L));
        TopicDelta second = new TopicDelta(first.apply());
        second.replay(remove(2, 20L));
        assertEquals(Map.of(2, new RemovedPartition(20L, 0), 3, new RemovedPartition(30L, 0)),
            second.apply().removedPartitions());
        // Only the removal of this delta is reported as a change.
        assertEquals(Set.of(2), second.removedPartitions());
        assertNull(second.removedPartitionFinalOffset(3));
    }

    @Test
    public void testRemovalInTheSameDeltaAsItsDrainRecords() {
        TopicImage image = createTopicImage(3, 0, 1);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(drain(2, SEALED));
        delta.replay(drain(2, READY));
        delta.replay(remove(2, 77L));
        assertTrue(delta.drainingPartitions().isEmpty());
        assertEquals(Set.of(2), delta.removedPartitions());
        TopicImage applied = delta.apply();
        assertTrue(applied.drains().isEmpty());
        assertEquals(Set.of(0, 1), applied.partitions().keySet());
    }

    @Test
    public void testRemovalOfAnIdThatTheTopicDoesNotHave() {
        TopicImage image = createTopicImage(3, 0, 1);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(remove(7, 5L));
        assertNull(delta.partitionBeforeRemoval(7));
        assertNull(delta.removedPartitionFinalOffset(7));
        TopicImage applied = delta.apply();
        assertEquals(image.partitions(), applied.partitions());
        assertTrue(applied.removedPartitions().isEmpty());
    }

    @Test
    public void testApplyExcludesRemovedPartitions() {
        TopicImage image = createTopicImage(4, 0, 1, 2);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(remove(3, 0L));

        TopicImage applied = delta.apply();
        assertEquals(3, applied.partitions().size());
        assertFalse(applied.partitions().containsKey(3));
    }

    @Test
    public void testPartitionChangedAndRemovedInOneDelta() {
        TopicImage image = createTopicImage(3, 0, 1);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(new PartitionChangeRecord().setTopicId(TOPIC_ID).setPartitionId(2).setLeader(1));
        delta.replay(remove(2, 9L));
        assertFalse(delta.partitionChanges().containsKey(2));
        assertEquals(Set.of(0, 1), delta.apply().partitions().keySet());
    }

    // ---- recreation

    @Test
    public void testRecreationInALaterDeltaDropsTheRemovedEntry() {
        TopicImage image = createTopicImage(3, 0, 1);
        TopicDelta removal = new TopicDelta(image);
        removal.replay(remove(2, 77L));
        TopicImage removed = removal.apply();
        assertTrue(removed.isPartitionRemoved(2));

        TopicDelta recreation = new TopicDelta(removed);
        recreation.replay(recreated(2, 1, 77L, 0, 1));
        TopicImage applied = recreation.apply();
        assertFalse(applied.isPartitionRemoved(2));
        assertTrue(applied.removedPartitions().isEmpty());
        assertEquals(1, applied.partitions().get(2).startLeaderEpoch);
        assertEquals(1, applied.partitions().get(2).leaderEpoch);
        assertEquals(77L, applied.partitions().get(2).startOffset);
        // The previous image had no such partition, so for this delta the ID is simply new.
        assertTrue(recreation.recreatedPartitions().isEmpty());
        assertTrue(recreation.removedPartitions().isEmpty());
        assertEquals(State.NOT_DRAINING, applied.drainState(2));
    }

    @Test
    public void testRecreationKeepsTheEntriesOfOtherRemovedIds() {
        TopicImage image = createTopicImage(4, 0, 1);
        TopicDelta removal = new TopicDelta(image);
        removal.replay(remove(3, 30L));
        removal.replay(remove(2, 20L));
        TopicDelta recreation = new TopicDelta(removal.apply());
        recreation.replay(recreated(2, 1, 20L, 0, 1));
        assertEquals(Map.of(3, new RemovedPartition(30L, 0)), recreation.apply().removedPartitions());
    }

    @Test
    public void testRemoveThenRecreateInSameDelta() {
        TopicImage image = createTopicImage(3, 0, 1);
        PartitionRegistration before = image.partitions().get(2);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(remove(2, 77L));
        delta.replay(recreated(2, 1, 77L, 1, 0));

        TopicImage applied = delta.apply();
        assertEquals(3, applied.partitions().size());
        assertEquals(1, applied.partitions().get(2).leader);
        assertEquals(1, applied.partitions().get(2).startLeaderEpoch);
        assertEquals(77L, applied.partitions().get(2).startOffset);
        assertTrue(delta.removedPartitions().isEmpty());
        assertTrue(applied.removedPartitions().isEmpty());
        // What the delta removed is still known, so that the replicas which hold the removed data can be cleaned up.
        assertEquals(Set.of(2), delta.recreatedPartitions());
        assertEquals(before, delta.partitionBeforeRemoval(2));
        assertEquals(77L, delta.removedPartitionFinalOffset(2));

        // The old replica is deleted and the new registration starts from scratch.
        assertEquals(Set.of(tp(2)), delta.localChanges(0).deletes());
        assertTrue(delta.localChanges(0).followers().containsKey(tp(2)));
        assertEquals(Set.of(tp(2)), delta.localChanges(1).deletes());
        assertTrue(delta.localChanges(1).electedLeaders().containsKey(tp(2)));
        assertTrue(delta.localChanges(1).leaders().containsKey(tp(2)));
        assertTrue(delta.localChanges(1).directoryIds().keySet().stream().anyMatch(id -> id.partition() == 2));
    }

    @Test
    public void testRecreationOnOtherBrokersDeletesTheOldReplicaOnly() {
        TopicImage image = createTopicImage(3, 0, 1);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(remove(2, 77L));
        delta.replay(recreated(2, 1, 77L, 2, 3));

        LocalReplicaChanges oldReplica = delta.localChanges(0);
        assertEquals(Set.of(tp(2)), oldReplica.deletes());
        assertTrue(oldReplica.leaders().isEmpty());
        assertTrue(oldReplica.followers().isEmpty());

        LocalReplicaChanges newLeader = delta.localChanges(2);
        assertTrue(newLeader.deletes().isEmpty());
        assertTrue(newLeader.electedLeaders().containsKey(tp(2)));
        LocalReplicaChanges newFollower = delta.localChanges(3);
        assertTrue(newFollower.deletes().isEmpty());
        assertTrue(newFollower.followers().containsKey(tp(2)));
    }

    @Test
    public void testRecreatedPartitionRemovedAgainInSameDelta() {
        TopicImage image = createTopicImage(3, 0, 1);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(remove(2, 77L));
        delta.replay(recreated(2, 1, 77L, 1, 0));
        delta.replay(remove(2, 99L));

        assertEquals(Set.of(2), delta.removedPartitions());
        assertTrue(delta.recreatedPartitions().isEmpty());
        TopicImage applied = delta.apply();
        assertEquals(2, applied.partitions().size());
        // The entry describes the partition that was removed last: its final offset and its leader epoch.
        assertEquals(Map.of(2, new RemovedPartition(99L, 1)), applied.removedPartitions());
        assertEquals(99L, delta.removedPartitionFinalOffset(2));
        assertEquals(Set.of(tp(2)), delta.localChanges(0).deletes());
        assertTrue(delta.localChanges(0).followers().isEmpty());
        assertTrue(delta.localChanges(1).leaders().isEmpty());
    }

    @Test
    public void testRecreationIsRecognizedByTheStartLeaderEpoch() {
        // The registration of an ID is replaced by one that continues after a removal which this delta did not see.
        TopicImage image = createTopicImage(3, 0, 1);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(recreated(2, 4, 77L, 0, 1));
        assertEquals(Set.of(2), delta.recreatedPartitions());
        assertEquals(Set.of(tp(2)), delta.localChanges(0).deletes());
        assertTrue(delta.localChanges(0).electedLeaders().containsKey(tp(2)));
        assertNull(delta.removedPartitionFinalOffset(2));
    }

    @Test
    public void testPartitionRecordWithTheSameStartLeaderEpochIsNotARecreation() {
        TopicImage image = createTopicImage(3, 0, 1);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(recreated(2, 0, 0L, 0, 1).setPartitionEpoch(3));
        assertTrue(delta.recreatedPartitions().isEmpty());
        assertTrue(delta.localChanges(0).deletes().isEmpty());
    }

    @Test
    public void testRecreatedPartitionCanDrainAgainInTheSameDelta() {
        TopicImage image = applyEach(createTopicImage(3, 0, 1), drain(2, READY));
        TopicDelta delta = new TopicDelta(image);
        delta.replay(remove(2, 77L));
        delta.replay(recreated(2, 1, 77L, 0, 1));
        // Nothing of the drain of the removed partition is left.
        assertEquals(State.NOT_DRAINING, delta.apply().drainState(2));

        delta.replay(drain(2, GRACE));
        TopicImage applied = delta.apply();
        assertEquals(State.WRITE_GRACE, applied.drainState(2));
        assertEquals(Map.of(2, GRACE), applied.drains());
        assertFalse(applied.isDrainConfirmed(2));
    }

    @Test
    public void testConfirmationOfARemovedPartitionDoesNotConfirmTheRecreatedOne() {
        // The removed partition was confirmed at partition epoch 0, which is also where the recreated one starts.
        TopicImage image = applyEach(createTopicImage(3, 0, 1), drain(2, CONFIRMED));
        assertTrue(image.isDrainConfirmed(2));
        TopicDelta delta = new TopicDelta(image);
        delta.replay(remove(2, 77L));
        delta.replay(recreated(2, 1, 77L, 0, 1));
        delta.replay(drain(2, FENCED));
        TopicImage applied = delta.apply();
        assertEquals(0, applied.partitions().get(2).partitionEpoch);
        assertFalse(applied.isDrainConfirmed(2));
        assertEquals(State.WRITES_FENCED, applied.drainState(2));
    }

    @Test
    public void testTopicRecordCarriesTheRemovedPartitions() {
        TopicRecord record = new TopicRecord().setName(TOPIC_NAME).setTopicId(TOPIC_ID);
        record.removedPartitions().add(new TopicRecord.RemovedPartition().setPartitionId(3).setFinalOffset(30L).setFinalLeaderEpoch(4));
        record.removedPartitions().add(new TopicRecord.RemovedPartition().setPartitionId(2).setFinalOffset(20L).setFinalLeaderEpoch(1));
        TopicDelta delta = TopicDelta.fromRecord(record, null);
        assertEquals(TOPIC_NAME, delta.name());
        assertEquals(TOPIC_ID, delta.id());
        delta.replay(recreated(0, 0, 0L, 0, 1).setPartitionEpoch(0));
        TopicImage applied = delta.apply();
        assertEquals(Map.of(2, new RemovedPartition(20L, 1), 3, new RemovedPartition(30L, 4)), applied.removedPartitions());
        assertEquals(Set.of(0), applied.partitions().keySet());
    }

    @Test
    public void testTopicRecordWithoutRemovedPartitions() {
        TopicDelta delta = TopicDelta.fromRecord(new TopicRecord().setName(TOPIC_NAME).setTopicId(TOPIC_ID), null);
        assertTrue(delta.apply().removedPartitions().isEmpty());
        assertTrue(delta.apply().partitions().isEmpty());
    }

    // ---- local changes

    @Test
    public void testDrainRecordDuringTheGracePeriodLeavesReplicasOpen() {
        TopicImage image = createTopicImage(4, 0, 1, 2);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(drain(2, GRACE));
        delta.replay(drain(3, GRACE));

        LocalReplicaChanges changes = delta.localChanges(0);
        assertEquals(Map.of(tp(2), WriteState.OPEN, tp(3), WriteState.OPEN), changes.writeStates());
        // Draining is not deletion, and it changes neither leaders nor followers.
        assertTrue(changes.deletes().isEmpty());
        assertTrue(changes.leaders().isEmpty());
        assertTrue(changes.followers().isEmpty());
        assertTrue(changes.electedLeaders().isEmpty());
    }

    static Stream<Arguments> writeStates() {
        return Stream.of(
            Arguments.of(GRACE, WriteState.OPEN),
            Arguments.of(FENCED, WriteState.FENCED),
            Arguments.of(CONFIRMED, WriteState.FENCED),
            Arguments.of(SEALED, WriteState.SEALED),
            Arguments.of(READY, WriteState.SEALED));
    }

    @ParameterizedTest
    @MethodSource("writeStates")
    public void testWriteStateFollowsTheDrainRecord(PartitionDrain drain, WriteState expected) {
        TopicImage image = createTopicImage(3, 0, 1, 2);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(drain(2, drain));
        // Leader and followers alike.
        for (int brokerId : List.of(0, 1, 2)) {
            assertEquals(Map.of(tp(2), expected), delta.localChanges(brokerId).writeStates());
        }
        assertEquals(expected, WriteState.of(drain));
    }

    @Test
    public void testWriteStateOfNoDrainIsOpen() {
        assertEquals(WriteState.OPEN, WriteState.of(null));
    }

    @Test
    public void testWriteStateIsNotReportedToABrokerWithoutAReplica() {
        TopicImage image = createTopicImage(4, 0, 1);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(drain(2, FENCED));
        assertTrue(delta.localChanges(5).writeStates().isEmpty());
    }

    @ParameterizedTest
    @MethodSource("writeStates")
    public void testCancellationReopensTheReplica(PartitionDrain drain, WriteState ignored) {
        TopicImage draining = applyEach(createTopicImage(3, 0, 1), drain(2, drain));
        TopicDelta resumed = new TopicDelta(draining);
        resumed.replay(cancel(2));
        LocalReplicaChanges changes = resumed.localChanges(0);
        assertEquals(Map.of(tp(2), WriteState.OPEN), changes.writeStates());
        // The log is kept.
        assertTrue(changes.deletes().isEmpty());
    }

    @Test
    public void testOnlyThePartitionsOfTheDeltaAreReported() {
        TopicImage draining = applyEach(createTopicImage(4, 0, 1), drain(2, FENCED), drain(3, FENCED));
        TopicDelta delta = new TopicDelta(draining);
        delta.replay(drain(3, SEALED));
        assertEquals(Map.of(tp(3), WriteState.SEALED), delta.localChanges(0).writeStates());
        assertTrue(new TopicDelta(draining).localChanges(0).writeStates().isEmpty());
    }

    @Test
    public void testRemovalDeletesTheReplicaAndReportsNoWriteState() {
        TopicImage image = applyEach(createTopicImage(4, 0, 1, 2), drain(3, READY));
        TopicDelta delta = new TopicDelta(image);
        delta.replay(remove(3, 77L));

        LocalReplicaChanges changes = delta.localChanges(0);
        assertTrue(changes.writeStates().isEmpty());
        assertEquals(Set.of(tp(3)), changes.deletes());
        assertTrue(delta.localChanges(5).deletes().isEmpty());
    }

    @Test
    public void testSealAndRemovalInOneDelta() {
        TopicImage image = applyEach(createTopicImage(4, 0, 1, 2), drain(3, CONFIRMED));
        TopicDelta delta = new TopicDelta(image);
        delta.replay(drain(3, SEALED));
        delta.replay(drain(3, READY));
        delta.replay(remove(3, 77L));
        LocalReplicaChanges changes = delta.localChanges(1);
        assertTrue(changes.writeStates().isEmpty());
        assertEquals(Set.of(tp(3)), changes.deletes());
    }

    @Test
    public void testInheritedDrainStateFollowsANewReplica() {
        TopicImage draining = applyEach(createTopicImage(3, 0, 1), drain(2, FENCED));
        TopicDelta reassigned = new TopicDelta(draining);
        reassigned.replay(new PartitionChangeRecord()
            .setTopicId(TOPIC_ID).setPartitionId(2).setReplicas(List.of(0, 1, 2))
            .setDirectories(List.of(DirectoryId.UNASSIGNED, DirectoryId.UNASSIGNED, DirectoryId.UNASSIGNED)));
        // The delta holds no drain record, but the replica that is new to broker 2 must start with the fence.
        assertEquals(Map.of(tp(2), WriteState.FENCED), reassigned.localChanges(2).writeStates());
        assertTrue(reassigned.localChanges(2).followers().containsKey(tp(2)));
    }

    @Test
    public void testInheritedSealFollowsANewLeader() {
        TopicImage sealed = applyEach(createTopicImage(3, 0, 1), drain(2, SEALED));
        TopicDelta delta = new TopicDelta(sealed);
        delta.replay(new PartitionChangeRecord().setTopicId(TOPIC_ID).setPartitionId(2).setLeader(1));
        assertEquals(Map.of(tp(2), WriteState.SEALED), delta.localChanges(1).writeStates());
        assertTrue(delta.localChanges(1).electedLeaders().containsKey(tp(2)));
    }

    @Test
    public void testChangeOfAnActivePartitionReportsNoWriteState() {
        TopicImage draining = applyEach(createTopicImage(3, 0, 1), drain(2, FENCED));
        TopicDelta delta = new TopicDelta(draining);
        delta.replay(new PartitionChangeRecord().setTopicId(TOPIC_ID).setPartitionId(0).setLeader(1));
        assertTrue(delta.localChanges(0).writeStates().isEmpty());
        assertTrue(delta.localChanges(1).writeStates().isEmpty());
    }

    @Test
    public void testChangeDuringTheGracePeriodReportsAnOpenReplica() {
        TopicImage draining = applyEach(createTopicImage(3, 0, 1), drain(2, GRACE));
        TopicDelta delta = new TopicDelta(draining);
        delta.replay(new PartitionChangeRecord().setTopicId(TOPIC_ID).setPartitionId(2).setLeader(1));
        assertEquals(Map.of(tp(2), WriteState.OPEN), delta.localChanges(1).writeStates());
    }

    @Test
    public void testReplicaThatLeavesADrainingPartitionIsDeleted() {
        TopicImage draining = applyEach(createTopicImage(3, 0, 1, 2), drain(2, FENCED));
        TopicDelta delta = new TopicDelta(draining);
        delta.replay(new PartitionChangeRecord().setTopicId(TOPIC_ID).setPartitionId(2)
            .setReplicas(List.of(0, 1)).setIsr(List.of(0, 1))
            .setDirectories(List.of(DirectoryId.UNASSIGNED, DirectoryId.UNASSIGNED)));
        LocalReplicaChanges changes = delta.localChanges(2);
        assertEquals(Set.of(tp(2)), changes.deletes());
        assertTrue(changes.writeStates().isEmpty());
    }

    @Test
    public void testLocalChangesWithoutWriteStates() {
        LocalReplicaChanges changes = new LocalReplicaChanges(Set.of(), Map.of(), Map.of(), Map.of(), Map.of(), Map.of());
        assertTrue(changes.writeStates().isEmpty());
        assertTrue(new TopicDelta(createTopicImage(3, 0, 1)).localChanges(0).writeStates().isEmpty());
    }

    @Test
    public void testWriteStateValues() {
        // The broker tells these three apart; a fourth would need a decision there.
        assertEquals(List.of(WriteState.OPEN, WriteState.FENCED, WriteState.SEALED), List.of(WriteState.values()));
    }

    @Test
    public void testLocalChangesToStringMentionsWriteStates() {
        TopicImage image = createTopicImage(3, 0, 1);
        TopicDelta delta = new TopicDelta(image);
        delta.replay(drain(2, SEALED));
        assertTrue(delta.localChanges(0).toString().contains("writeStates = {" + tp(2) + "=SEALED}"));
    }
}
