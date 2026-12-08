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
import org.apache.kafka.common.metadata.ClearElrRecord;
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RemovePartitionRecord;
import org.apache.kafka.common.metadata.RemoveTopicRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.image.LocalReplicaChanges.WriteState;
import org.apache.kafka.image.writer.ImageWriterOptions;
import org.apache.kafka.image.writer.RecordListWriter;
import org.apache.kafka.image.writer.UnwritableMetadataException;
import org.apache.kafka.metadata.PartitionDrain;
import org.apache.kafka.metadata.PartitionDrain.State;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.RemovedPartition;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.common.MetadataVersion;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.apache.kafka.metadata.RecordTestUtils.replayAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Snapshots, coalesced deltas and metadata versions: what the metadata image keeps of drains, removals and
 * recreations when it is written and loaded again, and what a broker is told to do with its replicas.
 */
class ImagePartitionDeletionReviewTest {
    private static final String NAME = "deletion-review";
    private static final Uuid ID = Uuid.randomUuid();
    private static final int LEADER_EPOCH = 4;
    private static final int PARTITION_EPOCH = 7;
    private static final ImageWriterOptions OPTIONS =
        new ImageWriterOptions.Builder(MetadataVersion.IBP_4_5_IV2).setEligibleLeaderReplicasEnabled(true).build();

    private static final PartitionDrain GRACE =
        new PartitionDrain(2000L, 1000L, false, PartitionDrain.NO_CONFIRMATION, false, PartitionDrain.NO_FINAL_OFFSET);
    private static final PartitionDrain FENCED = GRACE.fenced(1000L);
    private static final PartitionDrain CONFIRMED = FENCED.confirmed(PARTITION_EPOCH);
    private static final PartitionDrain SEALED = CONFIRMED.seal();
    private static final PartitionDrain READY = SEALED.withFinalOffset(77L);

    private static PartitionRecord partitionRecord(Uuid topicId, int partitionId, boolean hasElr) {
        return new PartitionRecord().setTopicId(topicId).setPartitionId(partitionId)
            .setReplicas(List.of(0, 1, 2)).setDirectories(List.of(DirectoryId.MIGRATING, DirectoryId.MIGRATING, DirectoryId.MIGRATING))
            .setIsr(List.of(0, 1)).setLeader(0).setLeaderEpoch(LEADER_EPOCH).setPartitionEpoch(PARTITION_EPOCH)
            .setEligibleLeaderReplicas(hasElr ? List.of(2) : List.of());
    }

    private static TopicImage topic(int count, boolean hasElr) {
        Map<Integer, PartitionRegistration> partitions = new HashMap<>();
        for (int id = 0; id < count; id++) {
            partitions.put(id, new PartitionRegistration(partitionRecord(ID, id, hasElr)));
        }
        return new TopicImage(NAME, ID, partitions);
    }

    private static TopicImage withDrains(TopicImage topic, Map<Integer, PartitionDrain> drains) {
        return new TopicImage(topic.name(), topic.id(), topic.partitions(), drains, topic.removedPartitions());
    }

    private static List<ApiMessageAndVersion> write(TopicImage topic, ImageWriterOptions options) {
        RecordListWriter writer = new RecordListWriter();
        topic.write(writer, options);
        return writer.records();
    }

    private static List<ApiMessageAndVersion> write(TopicImage topic, MetadataVersion version, List<String> losses) {
        return write(topic, new ImageWriterOptions.Builder(version)
            .setEligibleLeaderReplicasEnabled(version.isElrSupported())
            .setLossHandler(loss -> losses.add(loss.loss())).build());
    }

    /**
     * Load a snapshot that holds exactly the given topic on top of the previous image.
     */
    private static TopicsDelta loadSnapshot(TopicsImage previous, TopicImage snapshotTopic) {
        TopicsDelta restored = new TopicsDelta(previous);
        replayAll(restored, write(snapshotTopic, OPTIONS));
        restored.finishSnapshot();
        return restored;
    }

    private static TopicPartition tp(int partitionId) {
        return new TopicPartition(NAME, partitionId);
    }

    static Stream<Arguments> drainSteps() {
        return Stream.of(
            Arguments.of(GRACE, State.WRITE_GRACE, WriteState.OPEN),
            Arguments.of(FENCED, State.WRITES_FENCED, WriteState.FENCED),
            Arguments.of(CONFIRMED, State.CONFIRMED, WriteState.FENCED),
            Arguments.of(SEALED, State.SEALED, WriteState.SEALED),
            Arguments.of(READY, State.READY_FOR_REMOVAL, WriteState.SEALED));
    }

    // ---- snapshot round trips

    @ParameterizedTest
    @MethodSource("drainSteps")
    void testSnapshotRoundTripOfEveryDrainStep(PartitionDrain drain, State state, WriteState ignored) {
        TopicImage image = withDrains(topic(4, false), Map.of(3, drain));
        List<ApiMessageAndVersion> records = write(image, OPTIONS);

        // The snapshot repeats the complete drain state of the partition.
        List<PartitionDrainingRecord> drainRecords = records.stream()
            .filter(record -> record.message() instanceof PartitionDrainingRecord)
            .map(record -> (PartitionDrainingRecord) record.message()).toList();
        assertEquals(List.of(drain.toRecord(ID, 3)), drainRecords);

        TopicsDelta restored = new TopicsDelta(TopicsImage.EMPTY);
        replayAll(restored, records);
        restored.finishSnapshot();
        TopicImage restoredTopic = restored.apply().getTopic(ID);
        assertEquals(image, restoredTopic);
        assertEquals(state, restoredTopic.drainState(3));
        assertEquals(Map.of(3, drain), restoredTopic.drains());
    }

    @Test
    void testSnapshotRoundTripOfATailAtDifferentSteps() {
        TopicImage image = withDrains(topic(6, false), Map.of(1, GRACE, 2, FENCED, 3, CONFIRMED, 4, SEALED, 5, READY));
        TopicImage restored = loadSnapshot(TopicsImage.EMPTY, image).apply().getTopic(ID);
        assertEquals(image, restored);
        assertEquals(List.of(State.NOT_DRAINING, State.WRITE_GRACE, State.WRITES_FENCED, State.CONFIRMED, State.SEALED,
            State.READY_FOR_REMOVAL), List.of(0, 1, 2, 3, 4, 5).stream().map(restored::drainState).toList());
        assertEquals(1, restored.activePartitionCount());
    }

    @Test
    void testSnapshotWritesDrainRecordsAfterThePartitionsInIdOrder() {
        TopicImage image = withDrains(topic(4, false), Map.of(3, SEALED, 1, GRACE, 2, FENCED));
        List<ApiMessageAndVersion> records = write(image, OPTIONS);
        assertInstanceOf(TopicRecord.class, records.get(0).message());
        for (int i = 1; i <= 4; i++) {
            assertInstanceOf(PartitionRecord.class, records.get(i).message());
        }
        assertEquals(List.of(1, 2, 3), records.subList(5, records.size()).stream()
            .map(record -> ((PartitionDrainingRecord) record.message()).partitionId()).toList());
        assertEquals(8, records.size());
        records.subList(5, 8).forEach(record -> assertEquals(0, record.version()));
    }

    @Test
    void testSnapshotRoundTripOfRemovedPartitions() {
        TopicImage original = topic(5, false);
        TopicImage image = new TopicImage(NAME, ID,
            Map.of(0, original.partitions().get(0), 1, original.partitions().get(1)), Map.of(),
            Map.of(4, new RemovedPartition(400L, 9), 2, new RemovedPartition(0L, 0), 3, new RemovedPartition(300L, 5)));
        List<ApiMessageAndVersion> records = write(image, OPTIONS);

        // The removed partitions leave no record of their own behind, so the topic record lists them, in ID order.
        TopicRecord topicRecord = (TopicRecord) records.get(0).message();
        assertEquals(1, records.get(0).version());
        assertEquals(List.of(
            new TopicRecord.RemovedPartition().setPartitionId(2).setFinalOffset(0L).setFinalLeaderEpoch(0),
            new TopicRecord.RemovedPartition().setPartitionId(3).setFinalOffset(300L).setFinalLeaderEpoch(5),
            new TopicRecord.RemovedPartition().setPartitionId(4).setFinalOffset(400L).setFinalLeaderEpoch(9)),
            topicRecord.removedPartitions());

        TopicImage restored = loadSnapshot(TopicsImage.EMPTY, image).apply().getTopic(ID);
        assertEquals(image, restored);
        assertTrue(restored.isPartitionRemoved(3));
        assertFalse(restored.isPartitionRemoved(1));
        assertFalse(restored.isPartitionRemoved(5));
    }

    @Test
    void testSnapshotRoundTripOfARecreatedPartition() {
        TopicImage original = topic(3, false);
        Map<Integer, PartitionRegistration> partitions = new HashMap<>(original.partitions());
        partitions.put(2, new PartitionRegistration(partitionRecord(ID, 2, false)
            .setLeaderEpoch(LEADER_EPOCH + 1).setPartitionEpoch(0).setStartLeaderEpoch(LEADER_EPOCH + 1).setStartOffset(77L)));
        TopicImage image = new TopicImage(NAME, ID, partitions);
        List<ApiMessageAndVersion> records = write(image, OPTIONS);

        PartitionRecord recreated = records.stream()
            .filter(record -> record.message() instanceof PartitionRecord partition && partition.partitionId() == 2)
            .map(record -> (PartitionRecord) record.message()).findFirst().orElseThrow();
        assertEquals(LEADER_EPOCH + 1, recreated.startLeaderEpoch());
        assertEquals(77L, recreated.startOffset());
        records.stream().filter(record -> record.message() instanceof PartitionRecord)
            .forEach(record -> assertEquals(3, record.version()));

        TopicImage restored = loadSnapshot(TopicsImage.EMPTY, image).apply().getTopic(ID);
        assertEquals(image, restored);
        assertEquals(LEADER_EPOCH + 1, restored.partitions().get(2).startLeaderEpoch);
        assertEquals(77L, restored.partitions().get(2).startOffset);
        assertEquals(0, restored.partitions().get(1).startLeaderEpoch);
        assertEquals(0L, restored.partitions().get(1).startOffset);
    }

    @Test
    void testSnapshotAfterPartialRemovalPreservesRemovedListAndDrains() {
        TopicImage original = topic(4, false);
        TopicImage partial = new TopicImage(NAME, ID,
            Map.of(0, original.partitions().get(0), 1, original.partitions().get(1), 2, original.partitions().get(2)),
            Map.of(2, SEALED), Map.of(3, new RemovedPartition(123L, LEADER_EPOCH)));

        TopicImage restored = loadSnapshot(TopicsImage.EMPTY, partial).apply().getTopic(ID);

        assertEquals(Set.of(0, 1, 2), restored.partitions().keySet());
        assertEquals(Map.of(3, new RemovedPartition(123L, LEADER_EPOCH)), restored.removedPartitions());
        assertEquals(Map.of(2, SEALED), restored.drains());
        assertEquals(State.SEALED, restored.drainState(2));
    }

    @Test
    void testConfirmedDrainSurvivesASnapshot() {
        TopicsDelta draining = new TopicsDelta(TopicsImage.EMPTY.including(topic(3, false)));
        draining.replay(FENCED.toRecord(ID, 2));
        draining.replay(CONFIRMED.toRecord(ID, 2));
        TopicsImage confirmed = draining.apply();
        assertTrue(confirmed.getTopic(ID).isDrainConfirmed(2));

        // A broker or controller that starts from a snapshot sees the same confirmation.
        TopicsDelta restored = loadSnapshot(TopicsImage.EMPTY, confirmed.getTopic(ID));
        assertEquals(confirmed, restored.apply());
        assertTrue(restored.apply().getTopic(ID).isDrainConfirmed(2));
        assertEquals(State.CONFIRMED, restored.apply().getTopic(ID).drainState(2));
    }

    @Test
    void testSnapshotOfATopicWithoutDrainsOrRemovalsHasNoExtraRecords() {
        List<ApiMessageAndVersion> records = write(topic(3, false), OPTIONS);
        assertEquals(4, records.size());
        assertTrue(((TopicRecord) records.get(0).message()).removedPartitions().isEmpty());
        assertTrue(records.stream().noneMatch(record -> record.message() instanceof PartitionDrainingRecord));
    }

    // ---- metadata versions

    @Test
    void testRecordVersionsFollowTheMetadataVersion() {
        TopicImage image = topic(2, false);
        List<ApiMessageAndVersion> current = write(image, new ImageWriterOptions.Builder(MetadataVersion.IBP_4_5_IV2).build());
        assertEquals(1, current.get(0).version(), "TopicRecord version at IBP_4_5_IV2");
        assertEquals(3, current.get(1).version(), "PartitionRecord version at IBP_4_5_IV2");

        // The versions that came with partition deletion are not written before the cluster supports it.
        List<ApiMessageAndVersion> previous = write(image, new ImageWriterOptions.Builder(MetadataVersion.IBP_4_5_IV1).build());
        assertEquals(0, previous.get(0).version(), "TopicRecord version at IBP_4_5_IV1");
        assertEquals(2, previous.get(1).version(), "PartitionRecord version at IBP_4_5_IV1");
        // Without anything to say in the new fields, the records are the same.
        assertEquals(current.stream().map(ApiMessageAndVersion::message).toList(),
            previous.stream().map(ApiMessageAndVersion::message).toList());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class, names = {"IBP_4_5_IV1", "IBP_4_4_IV2", "IBP_4_0_IV1", "IBP_3_7_IV0"})
    void testOlderMetadataVersionWritesAPlainTopicWithoutLoss(MetadataVersion version) {
        List<String> losses = new ArrayList<>();
        List<ApiMessageAndVersion> records = write(topic(3, false), version, losses);
        assertEquals(List.of(), losses);
        assertEquals(4, records.size());
        assertEquals(0, records.get(0).version());
    }

    @ParameterizedTest
    @MethodSource("drainSteps")
    void testOlderMetadataVersionCannotHoldDrainState(PartitionDrain drain, State ignoredState, WriteState ignored) {
        TopicImage image = withDrains(topic(3, false), Map.of(2, drain));
        // By default the loss fails the write, so that a downgrade cannot silently discard a drain.
        UnwritableMetadataException e = assertThrows(UnwritableMetadataException.class,
            () -> write(image, new ImageWriterOptions.Builder(MetadataVersion.IBP_4_5_IV1).build()));
        assertEquals(MetadataVersion.IBP_4_5_IV1, e.metadataVersion());
        assertEquals("the drain state of one or more partitions", e.loss());

        // A caller that accepts the loss gets the topic without its drains.
        List<String> losses = new ArrayList<>();
        List<ApiMessageAndVersion> records = write(image, MetadataVersion.IBP_4_5_IV1, losses);
        assertEquals(List.of("the drain state of one or more partitions"), losses);
        assertTrue(records.stream().noneMatch(record -> record.message() instanceof PartitionDrainingRecord));
        TopicsDelta restored = new TopicsDelta(TopicsImage.EMPTY);
        replayAll(restored, records);
        assertEquals(topic(3, false), restored.apply().getTopic(ID));
    }

    @Test
    void testDrainLossIsReportedOncePerTopic() {
        List<String> losses = new ArrayList<>();
        write(withDrains(topic(4, false), Map.of(1, GRACE, 2, FENCED, 3, SEALED)), MetadataVersion.IBP_4_5_IV1, losses);
        assertEquals(List.of("the drain state of one or more partitions"), losses);
    }

    @Test
    void testOlderMetadataVersionCannotHoldRemovedPartitions() {
        TopicImage original = topic(3, false);
        TopicImage image = new TopicImage(NAME, ID, Map.of(0, original.partitions().get(0)), Map.of(),
            Map.of(1, new RemovedPartition(10L, 1), 2, new RemovedPartition(20L, 2)));
        UnwritableMetadataException e = assertThrows(UnwritableMetadataException.class,
            () -> write(image, new ImageWriterOptions.Builder(MetadataVersion.IBP_4_5_IV1).build()));
        assertEquals("the removed partitions of one or more topics", e.loss());

        List<String> losses = new ArrayList<>();
        List<ApiMessageAndVersion> records = write(image, MetadataVersion.IBP_4_5_IV1, losses);
        assertEquals(List.of("the removed partitions of one or more topics"), losses);
        assertEquals(0, records.get(0).version());
        assertTrue(((TopicRecord) records.get(0).message()).removedPartitions().isEmpty());
        // The record must be writable at the version that it is given.
        MessageUtil.toByteBufferAccessor(records.get(0).message(), records.get(0).version());
    }

    @Test
    void testOlderMetadataVersionCannotHoldTheStartOfARecreatedPartition() {
        TopicImage original = topic(2, false);
        Map<Integer, PartitionRegistration> partitions = new HashMap<>(original.partitions());
        partitions.put(1, new PartitionRegistration(partitionRecord(ID, 1, false)
            .setLeaderEpoch(5).setStartLeaderEpoch(5).setStartOffset(77L)));
        TopicImage image = new TopicImage(NAME, ID, partitions);
        UnwritableMetadataException e = assertThrows(UnwritableMetadataException.class,
            () -> write(image, new ImageWriterOptions.Builder(MetadataVersion.IBP_4_5_IV1).build()));
        assertEquals("the start leader epoch and start offset of one or more recreated partitions", e.loss());

        List<String> losses = new ArrayList<>();
        List<ApiMessageAndVersion> records = write(image, MetadataVersion.IBP_4_5_IV1, losses);
        assertEquals(List.of("the start leader epoch and start offset of one or more recreated partitions"), losses);
        for (ApiMessageAndVersion record : records.subList(1, records.size())) {
            PartitionRecord partition = (PartitionRecord) record.message();
            assertEquals(2, record.version());
            assertEquals(0, partition.startLeaderEpoch());
            assertEquals(0L, partition.startOffset());
            MessageUtil.toByteBufferAccessor(partition, record.version());
        }
    }

    @Test
    void testEveryKindOfLossIsReportedForOneTopic() {
        TopicImage original = topic(3, false);
        Map<Integer, PartitionRegistration> partitions = new HashMap<>();
        partitions.put(0, original.partitions().get(0));
        partitions.put(1, new PartitionRegistration(partitionRecord(ID, 1, false).setStartLeaderEpoch(3).setStartOffset(0L)));
        TopicImage image = new TopicImage(NAME, ID, partitions, Map.of(1, FENCED), Map.of(2, new RemovedPartition(20L, 2)));
        List<String> losses = new ArrayList<>();
        write(image, MetadataVersion.IBP_4_5_IV1, losses);
        assertEquals(List.of(
            "the removed partitions of one or more topics",
            "the start leader epoch and start offset of one or more recreated partitions",
            "the drain state of one or more partitions"), losses);
    }

    @Test
    void testRecreatedPartitionThatStartsAtOffsetZeroIsStillRecreated() {
        // The removed partition was empty, so only the start leader epoch tells the recreation apart.
        TopicImage image = new TopicImage(NAME, ID, Map.of(0, new PartitionRegistration(
            partitionRecord(ID, 0, false).setLeaderEpoch(3).setStartLeaderEpoch(3).setStartOffset(0L))));
        List<String> losses = new ArrayList<>();
        write(image, MetadataVersion.IBP_4_5_IV1, losses);
        assertEquals(List.of("the start leader epoch and start offset of one or more recreated partitions"), losses);

        TopicImage restored = loadSnapshot(TopicsImage.EMPTY, image).apply().getTopic(ID);
        assertEquals(3, restored.partitions().get(0).startLeaderEpoch);
        assertEquals(0L, restored.partitions().get(0).startOffset);
    }

    // ---- what a broker does with its replicas when it loads a snapshot

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void testSnapshotOmittingRemovedTailDeletesExistingLocalReplicas(int brokerId) {
        TopicImage previous = topic(4, false);
        TopicImage snapshot = new TopicImage(NAME, ID,
            Map.of(0, previous.partitions().get(0), 1, previous.partitions().get(1)), Map.of(),
            Map.of(2, new RemovedPartition(20L, LEADER_EPOCH), 3, new RemovedPartition(30L, LEADER_EPOCH)));

        TopicsDelta restored = loadSnapshot(TopicsImage.EMPTY.including(previous), snapshot);

        assertEquals(Set.of(0, 1), restored.apply().getTopic(ID).partitions().keySet());
        assertEquals(Set.of(tp(2), tp(3)), restored.localChanges(brokerId).deletes(),
            "A snapshot that omits removed IDs must stop replicas from the previously applied image");
        assertTrue(restored.localChanges(9).deletes().isEmpty());
        assertEquals(Set.of(2, 3), restored.changedTopic(ID).removedPartitions());
    }

    @Test
    void testSnapshotOmissionKnowsTheFinalOffsetFromTheRemovedList() {
        TopicImage previous = topic(4, false);
        TopicImage snapshot = new TopicImage(NAME, ID,
            Map.of(0, previous.partitions().get(0), 1, previous.partitions().get(1)), Map.of(),
            Map.of(2, new RemovedPartition(20L, LEADER_EPOCH), 3, new RemovedPartition(30L, LEADER_EPOCH)));

        TopicDelta delta = loadSnapshot(TopicsImage.EMPTY.including(previous), snapshot).changedTopic(ID);
        assertEquals(20L, delta.removedPartitionFinalOffset(2));
        assertEquals(30L, delta.removedPartitionFinalOffset(3));
        // A snapshot cannot tell who led the partition immediately before its removal.
        assertNull(delta.partitionBeforeRemoval(2));
        assertNull(delta.removedPartitionFinalOffset(1));
    }

    @Test
    void testSnapshotOmissionWithoutARemovedEntryHasNoFinalOffset() {
        // The snapshot was written at a metadata version that cannot list removed partitions.
        TopicImage previous = topic(3, false);
        TopicImage snapshot = new TopicImage(NAME, ID,
            Map.of(0, previous.partitions().get(0), 1, previous.partitions().get(1)));
        TopicsDelta restored = loadSnapshot(TopicsImage.EMPTY.including(previous), snapshot);
        assertEquals(Set.of(2), restored.changedTopic(ID).removedPartitions());
        assertNull(restored.changedTopic(ID).removedPartitionFinalOffset(2));
        assertEquals(Set.of(tp(2)), restored.localChanges(0).deletes());
    }

    @Test
    void testSnapshotOmissionIsNotCountedAsACommittedRemoval() {
        TopicImage previous = topic(4, false);
        TopicImage snapshot = new TopicImage(NAME, ID,
            Map.of(0, previous.partitions().get(0), 1, previous.partitions().get(1)));
        TopicsDelta restored = loadSnapshot(TopicsImage.EMPTY.including(previous), snapshot);
        assertEquals(0L, restored.numPartitionRemovals());
    }

    @Test
    void testSnapshotSkippingRemovalAndRecreationReplacesExistingLocalReplica() {
        TopicImage previous = topic(4, false);
        int removedLeaderEpoch = previous.partitions().get(3).leaderEpoch;
        PartitionRegistration recreated = new PartitionRegistration(partitionRecord(ID, 3, false)
            .setLeaderEpoch(removedLeaderEpoch + 1).setPartitionEpoch(0)
            .setStartLeaderEpoch(removedLeaderEpoch + 1).setStartOffset(55L));
        Map<Integer, PartitionRegistration> partitions = new HashMap<>(previous.partitions());
        partitions.put(3, recreated);
        TopicImage snapshot = new TopicImage(NAME, ID, partitions);

        TopicsDelta restored = loadSnapshot(TopicsImage.EMPTY.including(previous), snapshot);

        assertEquals(Set.of(3), restored.changedTopic(ID).recreatedPartitions());
        assertEquals(Set.of(tp(3)), restored.localChanges(0).deletes(),
            "A replica that holds removed data must not be adopted by the recreated partition ID");
        assertTrue(restored.localChanges(0).electedLeaders().containsKey(tp(3)));
        assertEquals(Set.of(tp(3)), restored.localChanges(1).deletes());
        assertTrue(restored.localChanges(1).followers().containsKey(tp(3)));
        TopicImage restoredTopic = restored.apply().getTopic(ID);
        assertEquals(recreated, restoredTopic.partitions().get(3));
        assertTrue(restoredTopic.removedPartitions().isEmpty());
        // The ID exists again, so the snapshot no longer says where the removed partition ended.
        assertNull(restored.changedTopic(ID).removedPartitionFinalOffset(3));
        assertTrue(restored.changedTopic(ID).removedPartitions().isEmpty());
    }

    @Test
    void testSnapshotWithTheSamePartitionsDeletesNothing() {
        TopicImage previous = withDrains(topic(3, false), Map.of(2, FENCED));
        TopicsDelta restored = loadSnapshot(TopicsImage.EMPTY.including(previous), previous);
        assertTrue(restored.localChanges(0).deletes().isEmpty());
        assertTrue(restored.changedTopic(ID).removedPartitions().isEmpty());
        assertTrue(restored.changedTopic(ID).recreatedPartitions().isEmpty());
        assertEquals(previous, restored.apply().getTopic(ID));
    }

    @ParameterizedTest
    @MethodSource("drainSteps")
    void testSnapshotRestoreInstallsExactlyTheRecordedFenceAndSeal(PartitionDrain drain, State ignored, WriteState expected) {
        // The broker does not compare WriteFenceMs with its own clock: only the recorded flags count.
        TopicImage snapshot = withDrains(topic(3, false), Map.of(2, drain));
        // A broker that starts without any metadata.
        TopicsDelta started = loadSnapshot(TopicsImage.EMPTY, snapshot);
        // A broker that already had the topic, before the drain started.
        TopicsDelta caughtUp = loadSnapshot(TopicsImage.EMPTY.including(topic(3, false)), snapshot);
        for (int brokerId : List.of(0, 1, 2)) {
            assertEquals(Map.of(tp(2), expected), started.localChanges(brokerId).writeStates());
            // A snapshot may have skipped a cancellation, so every partition that it describes is reconciled.
            assertEquals(Map.of(tp(0), WriteState.OPEN, tp(1), WriteState.OPEN, tp(2), expected),
                caughtUp.localChanges(brokerId).writeStates());
        }
        assertTrue(started.localChanges(9).writeStates().isEmpty());
        assertTrue(caughtUp.localChanges(9).writeStates().isEmpty());
    }

    @ParameterizedTest
    @MethodSource("drainSteps")
    void testSnapshotOmittingCanceledDrainResumesExistingReplica(PartitionDrain drain, State ignored, WriteState ignoredToo) {
        TopicImage active = topic(2, false);
        TopicImage previous = withDrains(active, Map.of(1, drain));

        TopicsDelta restored = loadSnapshot(TopicsImage.EMPTY.including(previous), active);

        assertEquals(active.partitions(), restored.apply().getTopic(ID).partitions());
        assertTrue(restored.apply().getTopic(ID).drainingPartitions().isEmpty());
        // The snapshot skipped the cancellation, so the fence and the seal are lifted by reconciliation.
        assertEquals(WriteState.OPEN, restored.localChanges(0).writeStates().get(tp(1)));
        assertTrue(restored.localChanges(0).deletes().isEmpty(), "A reopened partition keeps its log");
    }

    @Test
    void testSnapshotAdvancingADrainInstallsTheNewState() {
        TopicImage previous = withDrains(topic(3, false), Map.of(2, GRACE));
        TopicsDelta restored = loadSnapshot(TopicsImage.EMPTY.including(previous), withDrains(topic(3, false), Map.of(2, SEALED)));
        assertEquals(WriteState.SEALED, restored.localChanges(1).writeStates().get(tp(2)));
        assertEquals(State.SEALED, restored.apply().getTopic(ID).drainState(2));
    }

    // ---- coalesced deltas

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void testElrClearAfterRemovalDoesNotRecreateReplicaWork(int brokerId) {
        TopicImage previous = topic(2, true);
        TopicsDelta delta = new TopicsDelta(TopicsImage.EMPTY.including(previous));
        delta.replay(new RemovePartitionRecord().setTopicId(ID).setPartitionId(1).setFinalOffset(10L));
        // A following min.insync.replicas update can clear ELR in the same published delta.
        delta.replay(new ClearElrRecord().setTopicName(NAME));

        assertFalse(delta.apply().getTopic(ID).partitions().containsKey(1));
        LocalReplicaChanges changes = delta.localChanges(brokerId);
        assertEquals(Set.of(tp(1)), changes.deletes());
        assertFalse(changes.leaders().containsKey(tp(1)), "Deleted replicas must not become leaders again");
        assertFalse(changes.followers().containsKey(tp(1)), "Deleted replicas must not become followers again");
        assertTrue(changes.directoryIds().keySet().stream().noneMatch(tp -> tp.partition() == 1));
        assertFalse(changes.writeStates().containsKey(tp(1)), "A deleted replica has nothing left to write to");
        // The retained partition still has its ELR cleared.
        assertEquals(0, delta.apply().getTopic(ID).partitions().get(0).elr.length);
    }

    @Test
    void testClusterWideElrClearAfterRemovalDoesNotRecreateThePartition() {
        TopicsDelta delta = new TopicsDelta(TopicsImage.EMPTY.including(topic(2, true)));
        delta.replay(new RemovePartitionRecord().setTopicId(ID).setPartitionId(1).setFinalOffset(10L));
        delta.replay(new ClearElrRecord());
        assertEquals(Set.of(0), delta.apply().getTopic(ID).partitions().keySet());
        assertEquals(Map.of(1, new RemovedPartition(10L, LEADER_EPOCH)), delta.apply().getTopic(ID).removedPartitions());
    }

    @Test
    void testRemovalSupersedesEarlierLeadershipChangeInSameDelta() {
        TopicsDelta delta = new TopicsDelta(TopicsImage.EMPTY.including(topic(2, false)));
        delta.replay(new PartitionChangeRecord().setTopicId(ID).setPartitionId(1).setLeader(1));
        delta.replay(new RemovePartitionRecord().setTopicId(ID).setPartitionId(1).setFinalOffset(10L));

        for (int brokerId : List.of(0, 1)) {
            LocalReplicaChanges changes = delta.localChanges(brokerId);
            assertEquals(Set.of(tp(1)), changes.deletes());
            assertTrue(changes.leaders().isEmpty());
            assertTrue(changes.followers().isEmpty());
            assertTrue(changes.writeStates().isEmpty());
        }
        // The partition ended at the leader epoch that the election in the same delta gave it.
        assertEquals(Map.of(1, new RemovedPartition(10L, LEADER_EPOCH + 1)), delta.apply().getTopic(ID).removedPartitions());
    }

    @Test
    void testWholeLifecycleInOneDelta() {
        TopicsDelta delta = new TopicsDelta(TopicsImage.EMPTY.including(topic(3, false)));
        for (PartitionDrain drain : List.of(GRACE, FENCED, CONFIRMED, SEALED, READY)) {
            delta.replay(drain.toRecord(ID, 2));
        }
        delta.replay(new RemovePartitionRecord().setTopicId(ID).setPartitionId(2).setFinalOffset(77L));
        TopicImage applied = delta.apply().getTopic(ID);
        assertEquals(Set.of(0, 1), applied.partitions().keySet());
        assertTrue(applied.drains().isEmpty());
        assertEquals(Map.of(2, new RemovedPartition(77L, LEADER_EPOCH)), applied.removedPartitions());
        assertEquals(1L, delta.numPartitionRemovals());
        assertEquals(Set.of(tp(2)), delta.localChanges(2).deletes());
    }

    @Test
    void testNumPartitionRemovalsCountsEachCommittedRemovalOnce() {
        TopicsDelta delta = new TopicsDelta(TopicsImage.EMPTY.including(topic(4, false)));
        assertEquals(0L, delta.numPartitionRemovals());
        delta.replay(new RemovePartitionRecord().setTopicId(ID).setPartitionId(3).setFinalOffset(1L));
        delta.replay(new RemovePartitionRecord().setTopicId(ID).setPartitionId(2).setFinalOffset(1L));
        assertEquals(2L, delta.numPartitionRemovals());
        // A repeated record and a record for an ID that the topic never had change nothing.
        delta.replay(new RemovePartitionRecord().setTopicId(ID).setPartitionId(2).setFinalOffset(1L));
        delta.replay(new RemovePartitionRecord().setTopicId(ID).setPartitionId(9).setFinalOffset(1L));
        assertEquals(2L, delta.numPartitionRemovals());
        // The removal of a partition that the same delta created again counts as well.
        delta.replay(partitionRecord(ID, 2, false).setLeaderEpoch(5).setStartLeaderEpoch(5).setStartOffset(1L));
        delta.replay(new RemovePartitionRecord().setTopicId(ID).setPartitionId(2).setFinalOffset(3L));
        assertEquals(3L, delta.numPartitionRemovals());
        // Deleting the whole topic afterwards does not take the removals back, and is not one itself.
        delta.replay(new RemoveTopicRecord().setTopicId(ID));
        assertEquals(3L, delta.numPartitionRemovals());
    }

    @Test
    void testTopicDeletionDiscardsDrainsAndRemovedEntries() {
        TopicImage original = topic(3, false);
        TopicImage previous = new TopicImage(NAME, ID,
            Map.of(0, original.partitions().get(0), 1, original.partitions().get(1)),
            Map.of(1, SEALED), Map.of(2, new RemovedPartition(20L, LEADER_EPOCH)));
        TopicsDelta delta = new TopicsDelta(TopicsImage.EMPTY.including(previous));
        delta.replay(new RemoveTopicRecord().setTopicId(ID));
        assertNull(delta.apply().getTopic(ID));
        assertNull(delta.apply().getTopic(NAME));
        assertEquals(Set.of(tp(0), tp(1)), delta.localChanges(0).deletes());
        assertTrue(delta.localChanges(0).writeStates().isEmpty());
    }

    @Test
    void testRecreatedTopicDoesNotInheritRemovedTopicDrainOrRemovedEntries() {
        TopicImage original = topic(3, false);
        TopicImage previous = new TopicImage(NAME, ID, original.partitions(), Map.of(2, SEALED),
            Map.of(3, new RemovedPartition(30L, LEADER_EPOCH), 4, new RemovedPartition(40L, LEADER_EPOCH)));
        TopicsDelta delta = new TopicsDelta(TopicsImage.EMPTY.including(previous));
        delta.replay(new RemoveTopicRecord().setTopicId(ID));
        Uuid replacementId = Uuid.randomUuid();
        delta.replay(new TopicRecord().setName(NAME).setTopicId(replacementId));
        delta.replay(partitionRecord(replacementId, 0, false));

        TopicImage replacement = delta.apply().getTopic(NAME);
        assertEquals(replacementId, replacement.id());
        assertTrue(replacement.drainingPartitions().isEmpty());
        assertTrue(replacement.removedPartitions().isEmpty());
        assertEquals(Set.of(tp(0), tp(1), tp(2)), delta.localChanges(0).deletes());
        assertFalse(delta.localChanges(0).writeStates().containsKey(tp(2)));

        TopicsDelta restored = loadSnapshot(TopicsImage.EMPTY.including(previous), replacement);
        assertEquals(replacement, restored.apply().getTopic(NAME));
        assertEquals(Set.of(ID), restored.deletedTopicIds());
        assertTrue(restored.changedTopic(replacementId).removedPartitions().isEmpty());
        assertEquals(Set.of(tp(0), tp(1), tp(2)), restored.localChanges(0).deletes());
    }

    @Test
    void testRemovalRecreationAndNewDrainInOneDeltaMatchesTheStepwiseResult() {
        TopicImage previous = withDrains(topic(3, false), Map.of(2, CONFIRMED));
        PartitionRecord recreation = partitionRecord(ID, 2, false).setLeaderEpoch(LEADER_EPOCH + 1)
            .setStartLeaderEpoch(LEADER_EPOCH + 1).setStartOffset(77L).setPartitionEpoch(PARTITION_EPOCH);

        // The ID is removed and created again, and the recreated partition happens to reach the confirmed epoch.
        TopicsDelta recreating = new TopicsDelta(TopicsImage.EMPTY.including(previous));
        recreating.replay(new RemovePartitionRecord().setTopicId(ID).setPartitionId(2).setFinalOffset(77L));
        recreating.replay(recreation);
        TopicImage recreated = recreating.apply().getTopic(ID);
        assertFalse(recreated.drainingPartitions().contains(2));
        assertTrue(recreated.removedPartitions().isEmpty());

        TopicsDelta drainingAgain = new TopicsDelta(recreating.apply());
        drainingAgain.replay(FENCED.toRecord(ID, 2));
        TopicImage drainingRecreated = drainingAgain.apply().getTopic(ID);
        assertTrue(drainingRecreated.drainingPartitions().contains(2));
        assertFalse(drainingRecreated.isDrainConfirmed(2),
            "A confirmation of the removed partition must not confirm the partition that continues its ID");

        // The same holds when a single delta, such as a batch of catch-up records, spans the whole sequence.
        TopicsDelta coalesced = new TopicsDelta(TopicsImage.EMPTY.including(previous));
        coalesced.replay(new RemovePartitionRecord().setTopicId(ID).setPartitionId(2).setFinalOffset(77L));
        coalesced.replay(recreation);
        coalesced.replay(FENCED.toRecord(ID, 2));
        assertEquals(drainingRecreated, coalesced.apply().getTopic(ID));
        assertFalse(coalesced.apply().getTopic(ID).isDrainConfirmed(2));
        // The broker deletes the replica with the removed data and fences the new one.
        assertEquals(Set.of(tp(2)), coalesced.localChanges(1).deletes());
        assertEquals(WriteState.FENCED, coalesced.localChanges(1).writeStates().get(tp(2)));
    }

    @Test
    void testMetadataDeltaReplaysTheDrainAndRemovalRecords() {
        MetadataDelta delta = new MetadataDelta.Builder().setImage(MetadataImage.EMPTY).build();
        delta.replay(new TopicRecord().setName(NAME).setTopicId(ID));
        delta.replay(partitionRecord(ID, 0, false));
        delta.replay(partitionRecord(ID, 1, false));
        delta.replay(partitionRecord(ID, 2, false));
        delta.replay(SEALED.toRecord(ID, 1));
        delta.replay(READY.toRecord(ID, 2));
        delta.replay(new RemovePartitionRecord().setTopicId(ID).setPartitionId(2).setFinalOffset(77L));
        TopicImage applied = delta.apply(MetadataProvenance.EMPTY).topics().getTopic(ID);
        assertEquals(Set.of(0, 1), applied.partitions().keySet());
        assertEquals(Map.of(1, SEALED), applied.drains());
        assertEquals(Map.of(2, new RemovedPartition(77L, LEADER_EPOCH)), applied.removedPartitions());
    }

    // ---- record formats

    @Test
    void testDrainRecordWithoutAConfirmationReadsAsUnconfirmed() {
        PartitionDrainingRecord unconfirmed = FENCED.toRecord(ID, 2);
        PartitionDrainingRecord confirmed = FENCED.confirmed(0).toRecord(ID, 2);

        PartitionDrainingRecord parsedUnconfirmed = new PartitionDrainingRecord(
            new ByteBufferAccessor(MessageUtil.toByteBufferAccessor(unconfirmed, (short) 0).buffer()), (short) 0);
        assertEquals(-1, parsedUnconfirmed.confirmedPartitionEpoch());
        assertEquals(unconfirmed, parsedUnconfirmed);
        // Partition epoch zero is a real confirmation and must not be mistaken for the default.
        PartitionDrainingRecord parsedConfirmed = new PartitionDrainingRecord(
            new ByteBufferAccessor(MessageUtil.toByteBufferAccessor(confirmed, (short) 0).buffer()), (short) 0);
        assertEquals(0, parsedConfirmed.confirmedPartitionEpoch());
        assertEquals(confirmed, parsedConfirmed);
    }

    @Test
    void testRemovePartitionRecordRoundTrip() {
        RemovePartitionRecord record = new RemovePartitionRecord().setTopicId(ID).setPartitionId(2).setFinalOffset(Long.MAX_VALUE);
        RemovePartitionRecord parsed = new RemovePartitionRecord(
            new ByteBufferAccessor(MessageUtil.toByteBufferAccessor(record, (short) 0).buffer()), (short) 0);
        assertEquals(record, parsed);
        assertEquals(Long.MAX_VALUE, parsed.finalOffset());
    }

    @Test
    void testPartitionRecordWithoutAStartIsNoLargerThanBefore() {
        ObjectSerializationCache cache = new ObjectSerializationCache();
        PartitionRecord plain = partitionRecord(ID, 0, true);
        // The new fields are tagged: a partition that was never removed costs nothing.
        assertEquals(plain.size(cache, (short) 2), plain.size(new ObjectSerializationCache(), (short) 3));
        PartitionRecord recreated = partitionRecord(ID, 0, true).setStartLeaderEpoch(5).setStartOffset(77L);
        assertTrue(recreated.size(new ObjectSerializationCache(), (short) 3) > plain.size(new ObjectSerializationCache(), (short) 3));
        PartitionRecord parsed = new PartitionRecord(
            new ByteBufferAccessor(MessageUtil.toByteBufferAccessor(recreated, (short) 3).buffer()), (short) 3);
        assertEquals(recreated, parsed);
        assertThrows(RuntimeException.class, () -> MessageUtil.toByteBufferAccessor(recreated, (short) 2));
    }
}
