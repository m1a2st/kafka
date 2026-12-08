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
package org.apache.kafka.coordinator.group;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.OffsetDeleteRequestData;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.group.GroupCoordinatorShard.DeletedTopic;
import org.apache.kafka.coordinator.group.OffsetMetadataManagerTest.OffsetMetadataManagerTestContext;
import org.apache.kafka.image.MetadataImage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Which offsets the cleanup of removed partitions removes and which it keeps. The topic {@code foo} had four
 * partitions; partition 3 was removed at the final offset 30 and partition 2 at the final offset 20.
 */
public class OffsetMetadataManagerPartitionDeletionTest {
    private static final String GROUP = "group";
    private static final String OTHER_GROUP = "other-group";
    private static final String TOPIC = "foo";
    private static final String OTHER_TOPIC = "bar";
    private static final Uuid TOPIC_ID = new Uuid(3L, 5L);
    private static final Uuid OTHER_TOPIC_ID = new Uuid(7L, 9L);
    private static final long FINAL_OFFSET_2 = 20L;
    private static final long FINAL_OFFSET_3 = 30L;

    @ParameterizedTest
    @ValueSource(longs = {0L, 1L, 19L, 21L, 30L, 1000L, Long.MAX_VALUE})
    public void testCommittedOffsetOtherThanTheFinalOffsetIsRemoved(long committedOffset) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 2, committedOffset, 0);

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();

        assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), records);
        records.forEach(context::replay);
        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
    }

    @Test
    public void testCommittedOffsetEqualToTheFinalOffsetIsKept() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 2, FINAL_OFFSET_2, 0);
        context.commitOffset(GROUP, TOPIC, 3, FINAL_OFFSET_3, 0);

        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        assertEquals(FINAL_OFFSET_2, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        assertEquals(FINAL_OFFSET_3, context.offsetMetadataManager.offset(GROUP, TOPIC, 3).committedOffset);
    }

    @Test
    public void testLowerEqualAndHigherOffsetsOfDifferentGroups() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset("behind", TOPIC, 2, FINAL_OFFSET_2 - 1, 0);
        context.commitOffset("at-the-end", TOPIC, 2, FINAL_OFFSET_2, 0);
        context.commitOffset("beyond", TOPIC, 2, FINAL_OFFSET_2 + 1, 0);

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();

        assertEquals(Set.of(tombstone("behind", TOPIC, 2), tombstone("beyond", TOPIC, 2)), new HashSet<>(records));
        assertEquals(2, records.size());
        records.forEach(context::replay);
        assertFalse(context.hasOffset("behind", TOPIC, 2));
        assertFalse(context.hasOffset("beyond", TOPIC, 2));
        assertEquals(FINAL_OFFSET_2, context.offsetMetadataManager.offset("at-the-end", TOPIC, 2).committedOffset);
    }

    @Test
    public void testEachRemovedIdIsComparedWithItsOwnFinalOffset() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        // The final offset of one removed ID is not the final offset of another.
        context.commitOffset(GROUP, TOPIC, 2, FINAL_OFFSET_3, 0);
        context.commitOffset(GROUP, TOPIC, 3, FINAL_OFFSET_2, 0);
        context.commitOffset(OTHER_GROUP, TOPIC, 2, FINAL_OFFSET_2, 0);
        context.commitOffset(OTHER_GROUP, TOPIC, 3, FINAL_OFFSET_3, 0);

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();

        assertEquals(Set.of(tombstone(GROUP, TOPIC, 2), tombstone(GROUP, TOPIC, 3)), new HashSet<>(records));
        assertEquals(2, records.size());
        records.forEach(context::replay);
        assertTrue(context.hasOffset(OTHER_GROUP, TOPIC, 2));
        assertTrue(context.hasOffset(OTHER_GROUP, TOPIC, 3));
    }

    @Test
    public void testSeveralGroupsTopicsAndRemovedIds() {
        MetadataImage image = PartitionChanges.on(original())
            .remove(TOPIC_ID, 3, FINAL_OFFSET_3)
            .remove(TOPIC_ID, 2, FINAL_OFFSET_2)
            .remove(OTHER_TOPIC_ID, 2, 7L)
            .image();
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(image));
        // Retained partitions.
        context.commitOffset(GROUP, TOPIC, 0, 5L, 0);
        context.commitOffset(GROUP, TOPIC, 1, FINAL_OFFSET_2, 0);
        context.commitOffset(GROUP, OTHER_TOPIC, 0, 7L, 0);
        context.commitOffset(OTHER_GROUP, OTHER_TOPIC, 1, 8L, 0);
        // Removed partitions that the group had not read to the end.
        context.commitOffset(GROUP, TOPIC, 2, 3L, 0);
        context.commitOffset(GROUP, OTHER_TOPIC, 2, 6L, 0);
        context.commitOffset(OTHER_GROUP, TOPIC, 3, 29L, 0);
        // Removed partitions that the group had read to the end.
        context.commitOffset(GROUP, TOPIC, 3, FINAL_OFFSET_3, 0);
        context.commitOffset(OTHER_GROUP, TOPIC, 2, FINAL_OFFSET_2, 0);
        context.commitOffset(OTHER_GROUP, OTHER_TOPIC, 2, 7L, 0);

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();

        assertEquals(Set.of(
            tombstone(GROUP, TOPIC, 2),
            tombstone(GROUP, OTHER_TOPIC, 2),
            tombstone(OTHER_GROUP, TOPIC, 3)
        ), new HashSet<>(records));
        assertEquals(3, records.size());
        records.forEach(context::replay);

        assertEquals(5L, context.offsetMetadataManager.offset(GROUP, TOPIC, 0).committedOffset);
        assertEquals(FINAL_OFFSET_2, context.offsetMetadataManager.offset(GROUP, TOPIC, 1).committedOffset);
        assertEquals(7L, context.offsetMetadataManager.offset(GROUP, OTHER_TOPIC, 0).committedOffset);
        assertEquals(8L, context.offsetMetadataManager.offset(OTHER_GROUP, OTHER_TOPIC, 1).committedOffset);
        assertEquals(FINAL_OFFSET_3, context.offsetMetadataManager.offset(GROUP, TOPIC, 3).committedOffset);
        assertEquals(FINAL_OFFSET_2, context.offsetMetadataManager.offset(OTHER_GROUP, TOPIC, 2).committedOffset);
        assertEquals(7L, context.offsetMetadataManager.offset(OTHER_GROUP, OTHER_TOPIC, 2).committedOffset);
        assertNull(context.offsetMetadataManager.offset(GROUP, TOPIC, 2));
        assertNull(context.offsetMetadataManager.offset(GROUP, OTHER_TOPIC, 2));
        assertNull(context.offsetMetadataManager.offset(OTHER_GROUP, TOPIC, 3));
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
    }

    @Test
    public void testPartitionRemovedAtOffsetZero() {
        // The partition never held a record: its final offset is 0 and a group at 0 has read it to its end.
        MetadataImage image = PartitionChanges.on(original()).remove(TOPIC_ID, 3, 0L).image();
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(image));
        context.commitOffset(GROUP, TOPIC, 3, 0L, 0);
        context.commitOffset(OTHER_GROUP, TOPIC, 3, 1L, 0);

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();

        assertEquals(List.of(tombstone(OTHER_GROUP, TOPIC, 3)), records);
        records.forEach(context::replay);
        assertEquals(0L, context.offsetMetadataManager.offset(GROUP, TOPIC, 3).committedOffset);
    }

    @Test
    public void testNoCleanupBeforeTheFirstImage() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(GROUP, TOPIC, 2, 5L, 0);
        context.commitOffset(7L, GROUP, TOPIC, 3, 5L, 0, 0L);

        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
    }

    @Test
    public void testNoCleanupWithAnEmptyImage() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 2, 5L, 0);
        // An image without the topic is not evidence that a partition was removed.
        context.offsetMetadataManager.onMetadataUpdate(CoordinatorMetadataImage.EMPTY);

        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        assertTrue(context.hasOffset(GROUP, TOPIC, 2));
    }

    @Test
    public void testNoCleanupForAnUnknownTopic() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, "unknown-topic", 2, 5L, 0);
        context.commitOffset(GROUP, "unknown-topic", 3, 5L, 0);
        context.commitOffset(7L, GROUP, "unknown-topic", 2, 6L, 0, 0L);

        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
    }

    @Test
    public void testNoCleanupForANeverAllocatedId() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        // The topic never had the partitions 4 and 9, and no partition has a negative ID.
        context.commitOffset(GROUP, TOPIC, 4, 5L, 0);
        context.commitOffset(GROUP, TOPIC, 9, 5L, 0);
        context.commitOffset(7L, GROUP, TOPIC, 4, 6L, 0, 0L);

        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        assertTrue(context.hasOffset(GROUP, TOPIC, 4));
        assertTrue(context.hasOffset(GROUP, TOPIC, 9));
    }

    @Test
    public void testNoCleanupForAnExistingId() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 0, 5L, 0);
        context.commitOffset(GROUP, TOPIC, 1, FINAL_OFFSET_2 + 100, 0);
        context.commitOffset(7L, GROUP, TOPIC, 1, 6L, 0, 0L);
        context.commitOffset(GROUP, OTHER_TOPIC, 2, 5L, 0);

        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
    }

    @Test
    public void testNoCleanupForADrainingId() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(GROUP, TOPIC, 3, 5L, 0);
        context.commitOffset(7L, GROUP, TOPIC, 3, 6L, 0, 0L);
        MetadataImage draining = PartitionChanges.on(original()).drain(TOPIC_ID, 3).image();
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(draining));

        // A draining partition is retained: consumers still read it and commit their positions.
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());

        MetadataImage reopened = PartitionChanges.on(draining).reopen(TOPIC_ID, 3).image();
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(reopened));

        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        assertEquals(5L, context.offsetMetadataManager.offset(GROUP, TOPIC, 3).committedOffset);
        assertNotNull(context.offsetMetadataManager.pendingTransactionalOffset(7L, GROUP, TOPIC, 3));
    }

    @ParameterizedTest
    @ValueSource(longs = {0L, 19L, 20L, 21L})
    public void testNoCleanupForARecreatedId(long committedOffset) {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(GROUP, TOPIC, 2, committedOffset, 0);
        context.commitOffset(7L, OTHER_GROUP, TOPIC, 2, committedOffset, 0, 0L);
        // The coordinator observes partition 2 only after it was removed and created again. Whatever is stored
        // for it is handled like an offset below the log start offset, not by cleanup.
        MetadataImage recreated = PartitionChanges.on(original())
            .remove(TOPIC_ID, 3, FINAL_OFFSET_3)
            .remove(TOPIC_ID, 2, FINAL_OFFSET_2)
            .recreate(TOPIC_ID, 2, 5, FINAL_OFFSET_2)
            .image();
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(recreated));

        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        assertEquals(committedOffset, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        assertNotNull(context.offsetMetadataManager.pendingTransactionalOffset(7L, OTHER_GROUP, TOPIC, 2));
    }

    @Test
    public void testOffsetsLeftWhenTheIdIsCreatedAgainBeforeCleanupCompleted() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 2, 5L, 0);
        // The tombstone was generated but its write failed, and the ID is created again before the retry.
        assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), context.offsetMetadataManager.cleanupDeletedPartitions());
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(
            PartitionChanges.on(removedImage()).recreate(TOPIC_ID, 2, 4, FINAL_OFFSET_2).image()));

        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        assertEquals(5L, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
    }

    @Test
    public void testIdRemovedAgainIsCleanedAgainstItsNewFinalOffset() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        // Kept at the first removal.
        context.commitOffset(GROUP, TOPIC, 2, FINAL_OFFSET_2, 0);
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());

        // The ID is created again, written to and removed again at a higher final offset.
        MetadataImage removedAgain = PartitionChanges.on(
            PartitionChanges.on(removedImage()).recreate(TOPIC_ID, 2, 4, FINAL_OFFSET_2).image()
        ).remove(TOPIC_ID, 2, 45L).image();
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(removedAgain));
        context.commitOffset(OTHER_GROUP, TOPIC, 2, 45L, 0);

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();

        assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), records);
        records.forEach(context::replay);
        assertEquals(45L, context.offsetMetadataManager.offset(OTHER_GROUP, TOPIC, 2).committedOffset);
    }

    @Test
    public void testNoCleanupWhenTheRecordedTopicIdDiffers() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        // The offset was committed for another topic that had the same name.
        Uuid previousTopicId = new Uuid(11L, 13L);
        context.commitOffset(RecordBatch.NO_PRODUCER_ID, GROUP, previousTopicId, TOPIC, 2, 5L, 0, 0L);
        context.commitOffset(7L, OTHER_GROUP, previousTopicId, TOPIC, 3, 5L, 0, 0L);

        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        assertTrue(context.hasOffset(GROUP, TOPIC, 2));
        assertTrue(context.hasOffset(OTHER_GROUP, TOPIC, 3));
    }

    @Test
    public void testOffsetsRecordedWithAndWithoutTheTopicIdAreCleaned() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(RecordBatch.NO_PRODUCER_ID, "with-topic-id", TOPIC_ID, TOPIC, 2, 5L, 0, 0L);
        // Records written before topic IDs were stored carry the zero UUID.
        context.commitOffset(RecordBatch.NO_PRODUCER_ID, "without-topic-id", Uuid.ZERO_UUID, TOPIC, 2, 5L, 0, 0L);
        context.commitOffset(7L, "pending-with-topic-id", TOPIC_ID, TOPIC, 3, 5L, 0, 0L);
        context.commitOffset(8L, "pending-without-topic-id", Uuid.ZERO_UUID, TOPIC, 3, 5L, 0, 0L);

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();

        assertEquals(Set.of(
            tombstone("with-topic-id", TOPIC, 2),
            tombstone("without-topic-id", TOPIC, 2),
            tombstone("pending-with-topic-id", TOPIC, 3),
            tombstone("pending-without-topic-id", TOPIC, 3)
        ), new HashSet<>(records));
        assertEquals(4, records.size());
    }

    @Test
    public void testOffsetsOfTheSameNameAreSeparatedByTheirRecordedTopicId() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        Uuid previousTopicId = new Uuid(11L, 13L);
        context.commitOffset(RecordBatch.NO_PRODUCER_ID, "current", TOPIC_ID, TOPIC, 2, 5L, 0, 0L);
        context.commitOffset(RecordBatch.NO_PRODUCER_ID, "legacy", Uuid.ZERO_UUID, TOPIC, 2, 5L, 0, 0L);
        context.commitOffset(RecordBatch.NO_PRODUCER_ID, "previous", previousTopicId, TOPIC, 2, 5L, 0, 0L);
        context.commitOffset(GROUP, TOPIC, 0, 10L, 0);
        context.commitOffset(GROUP, TOPIC, 9, 90L, 0);

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();

        assertEquals(Set.of(tombstone("current", TOPIC, 2), tombstone("legacy", TOPIC, 2)), new HashSet<>(records));
        assertEquals(2, records.size());
        records.forEach(context::replay);
        assertFalse(context.hasOffset("current", TOPIC, 2));
        assertFalse(context.hasOffset("legacy", TOPIC, 2));
        assertEquals(5L, context.offsetMetadataManager.offset("previous", TOPIC, 2).committedOffset);
        assertTrue(context.hasOffset(GROUP, TOPIC, 0));
        assertTrue(context.hasOffset(GROUP, TOPIC, 9));
    }

    @Test
    public void testNoCleanupWhenTheTopicWasReplacedByOneOfTheSameName() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(RecordBatch.NO_PRODUCER_ID, GROUP, TOPIC_ID, TOPIC, 2, 5L, 0, 0L);
        context.commitOffset(RecordBatch.NO_PRODUCER_ID, OTHER_GROUP, Uuid.ZERO_UUID, TOPIC, 2, 5L, 0, 0L);
        // The topic was deleted and created again with two partitions: the new topic lists no removed partition.
        Uuid newTopicId = new Uuid(15L, 17L);
        context.offsetMetadataManager.onMetadataUpdate(
            new MetadataImageBuilder().addTopic(newTopicId, TOPIC, 2).buildCoordinatorMetadataImage());

        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());

        // Once the new topic removes its own partition 2, only offsets that may belong to it are cleaned.
        MetadataImage grownAndShrunk = PartitionChanges.on(new MetadataImageBuilder().addTopic(newTopicId, TOPIC, 3).build())
            .remove(newTopicId, 2, 50L).image();
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(grownAndShrunk));

        assertEquals(List.of(tombstone(OTHER_GROUP, TOPIC, 2)), context.offsetMetadataManager.cleanupDeletedPartitions());
    }

    @Test
    public void testCleanupIsRepeatedUntilItsTombstonesAreReplayed() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 2, 5L, 0);
        context.commitOffset(GROUP, TOPIC, 0, 5L, 0);
        List<CoordinatorRecord> expected = List.of(tombstone(GROUP, TOPIC, 2));

        // Generating the tombstone changes nothing: a write that fails is not replayed and is generated again.
        assertEquals(expected, context.offsetMetadataManager.cleanupDeletedPartitions());
        assertEquals(5L, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        assertEquals(expected, context.offsetMetadataManager.cleanupDeletedPartitions());

        expected.forEach(context::replay);

        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        assertEquals(5L, context.offsetMetadataManager.offset(GROUP, TOPIC, 0).committedOffset);
    }

    @Test
    public void testRolledBackTombstonesAreGeneratedAgain() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 2, 5L, 0);
        context.commitOffset(GROUP, TOPIC, 3, FINAL_OFFSET_3, 0);
        long rollbackOffset = context.lastWrittenOffset;
        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();
        records.forEach(context::replay);
        assertFalse(context.hasOffset(GROUP, TOPIC, 2));

        // The write of the tombstone fails and the runtime reverts the replayed state.
        context.snapshotRegistry.revertToSnapshot(rollbackOffset);

        assertEquals(5L, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        assertEquals(records, context.offsetMetadataManager.cleanupDeletedPartitions());
        assertEquals(FINAL_OFFSET_3, context.offsetMetadataManager.offset(GROUP, TOPIC, 3).committedOffset);
    }

    @Test
    public void testOneTombstoneForAllOffsetsStoredForOnePartition() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 2, 5L, 0);
        context.commitOffset(7L, GROUP, TOPIC, 2, 6L, 0, 0L);
        context.commitOffset(8L, GROUP, TOPIC, 2, 7L, 0, 0L);

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();

        assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), records);
        records.forEach(context::replay);
        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
        assertNull(context.offsetMetadataManager.pendingTransactionalOffset(7L, GROUP, TOPIC, 2));
        assertNull(context.offsetMetadataManager.pendingTransactionalOffset(8L, GROUP, TOPIC, 2));
    }

    @Test
    public void testLaterImageReplacesTheEarlierOne() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(GROUP, TOPIC, 2, 5L, 0);
        context.commitOffset(GROUP, TOPIC, 3, 5L, 0);
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(original()));
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());

        // Only the highest partition has been removed so far.
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(
            PartitionChanges.on(original()).remove(TOPIC_ID, 3, FINAL_OFFSET_3).image()));
        assertEquals(List.of(tombstone(GROUP, TOPIC, 3)), context.offsetMetadataManager.cleanupDeletedPartitions());

        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(removedImage()));
        assertEquals(Set.of(tombstone(GROUP, TOPIC, 2), tombstone(GROUP, TOPIC, 3)),
            new HashSet<>(context.offsetMetadataManager.cleanupDeletedPartitions()));
    }

    @Test
    public void testKeptOffsetSurvivesRepeatedCleanup() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 2, FINAL_OFFSET_2, 0);
        context.commitOffset(GROUP, TOPIC, 3, 1L, 0);

        for (int i = 0; i < 3; i++) {
            context.offsetMetadataManager.cleanupDeletedPartitions().forEach(context::replay);
            assertEquals(FINAL_OFFSET_2, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
            assertFalse(context.hasOffset(GROUP, TOPIC, 3));
        }
    }

    @Test
    public void testKeptOffsetIsRemovedWhenItsTopicIsDeleted() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 2, FINAL_OFFSET_2, 0);
        context.commitOffset(GROUP, OTHER_TOPIC, 0, 1L, 0);

        List<CoordinatorRecord> records = context.deleteTopics(List.of(new DeletedTopic(TOPIC_ID, TOPIC)));

        assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), records);
        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
        assertTrue(context.hasOffset(GROUP, OTHER_TOPIC, 0));
    }

    @Test
    public void testKeptOffsetIsRemovedByAnOffsetDeleteRequest() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 2, FINAL_OFFSET_2, 0);

        List<CoordinatorRecord> records = context.deleteOffsets(new OffsetDeleteRequestData()
            .setGroupId(GROUP)
            .setTopics(new OffsetDeleteRequestData.OffsetDeleteRequestTopicCollection(List.of(
                new OffsetDeleteRequestData.OffsetDeleteRequestTopic()
                    .setName(TOPIC)
                    .setPartitions(List.of(new OffsetDeleteRequestData.OffsetDeleteRequestPartition().setPartitionIndex(2)))
            ).iterator()))).records();

        assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), records);
        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
    }

    @Test
    public void testKeptOffsetIsRemovedWithItsGroup() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 2, FINAL_OFFSET_2, 0);
        context.commitOffset(GROUP, TOPIC, 0, 1L, 0);

        List<CoordinatorRecord> records = new ArrayList<>();
        assertEquals(2, context.deleteAllOffsets(GROUP, records));

        assertEquals(Set.of(tombstone(GROUP, TOPIC, 2), tombstone(GROUP, TOPIC, 0)), new HashSet<>(records));
        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
    }

    @Test
    public void testKeptOffsetExpiresUnderTheRetentionRules() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder()
            .withOffsetsRetentionMinutes(1)
            .build();
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(removedImage()));
        long commitTimestamp = context.time.milliseconds();
        context.commitOffset(GROUP, TOPIC, 2, FINAL_OFFSET_2, 0, commitTimestamp);
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());

        // The group is an empty classic group: its offsets expire after the retention time.
        List<CoordinatorRecord> records = new ArrayList<>();
        assertFalse(context.cleanupExpiredOffsets(GROUP, records));
        assertEquals(List.of(), records);

        context.time.sleep(60 * 1000L);
        assertTrue(context.cleanupExpiredOffsets(GROUP, records));
        assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), records);
        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
    }

    @Test
    public void testCleanupIgnoresWhetherTheGroupIsSubscribedToTheTopic() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 2, 5L, 0);
        context.commitOffset(GROUP, TOPIC, 3, FINAL_OFFSET_3, 0);
        // Offsets of a subscribed topic never expire, which is why retention cannot replace this cleanup.
        context.groupMetadataManager.getOrMaybeCreateClassicGroup(GROUP, true)
            .setSubscribedTopics(Optional.of(Set.of(TOPIC)));

        List<CoordinatorRecord> expired = new ArrayList<>();
        context.time.sleep(48 * 60 * 60 * 1000L);
        assertFalse(context.cleanupExpiredOffsets(GROUP, expired));
        assertEquals(List.of(), expired);

        assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), context.offsetMetadataManager.cleanupDeletedPartitions());
    }

    private static OffsetMetadataManagerTestContext contextWithRemovedPartitions() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(removedImage()));
        return context;
    }

    private static MetadataImage original() {
        return new MetadataImageBuilder()
            .addTopic(TOPIC_ID, TOPIC, 4)
            .addTopic(OTHER_TOPIC_ID, OTHER_TOPIC, 3)
            .build();
    }

    private static MetadataImage removedImage() {
        return PartitionChanges.on(original())
            .remove(TOPIC_ID, 3, FINAL_OFFSET_3)
            .remove(TOPIC_ID, 2, FINAL_OFFSET_2)
            .image();
    }

    private static CoordinatorRecord tombstone(String groupId, String topic, int partition) {
        return GroupCoordinatorRecordHelpers.newOffsetCommitTombstoneRecord(groupId, topic, partition);
    }
}
