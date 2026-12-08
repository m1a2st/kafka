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
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.message.OffsetFetchRequestData;
import org.apache.kafka.common.message.OffsetFetchResponseData;
import org.apache.kafka.common.requests.TransactionResult;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.group.OffsetMetadataManagerTest.OffsetMetadataManagerTestContext;
import org.apache.kafka.image.MetadataImage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The cleanup of the offsets of a removed partition together with transactional offset commits, and what
 * happens to offsets once the partition ID exists again. Partition 2 of the topic was removed at the final
 * offset 500.
 */
class OffsetPartitionDeletionReviewTest {
    private static final String GROUP = "deletion-review-group";
    private static final String TOPIC = "deletion-review-topic";
    private static final Uuid TOPIC_ID = new Uuid(7L, 11L);
    private static final long FINAL_OFFSET = 500L;
    private static final int RECREATED_START_LEADER_EPOCH = 5;

    @Test
    void cleanupOfOnePartitionPreservesTheRestOfAnOpenTransaction() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(GROUP, TOPIC, 2, 20L, 0);
        context.commitOffset(42L, GROUP, TOPIC, 2, 200L, 0, 0L);
        context.commitOffset(42L, GROUP, TOPIC, 0, 100L, 0, 0L);
        context.commitOffset(43L, GROUP, TOPIC, 2, 300L, 0, 0L);
        context.commitOffset(43L, GROUP, "other-topic", 2, 400L, 0, 0L);
        context.offsetMetadataManager.onMetadataUpdate(removedImage());

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();
        assertEquals(List.of(tombstone(GROUP)), records);
        records.forEach(context::replay);

        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
        assertNull(context.offsetMetadataManager.pendingTransactionalOffset(42L, GROUP, TOPIC, 2));
        assertNull(context.offsetMetadataManager.pendingTransactionalOffset(43L, GROUP, TOPIC, 2));
        assertTrue(context.offsetMetadataManager.hasPendingTransactionalOffsets(GROUP, TOPIC, 0));
        context.replayEndTransactionMarker(42L, TransactionResult.COMMIT);
        context.replayEndTransactionMarker(43L, TransactionResult.COMMIT);

        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
        assertEquals(100L, context.offsetMetadataManager.offset(GROUP, TOPIC, 0).committedOffset);
        assertEquals(400L, context.offsetMetadataManager.offset(GROUP, "other-topic", 2).committedOffset);
        assertFalse(context.offsetMetadataManager.hasPendingTransactionalOffsets(GROUP, TOPIC, 0));
    }

    @ParameterizedTest
    @EnumSource(TransactionResult.class)
    void transactionCompletionBeforeCleanupDoesNotHideTheOffsetsOfTheRemovedPartition(TransactionResult result) {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(GROUP, TOPIC, 2, 20L, 0);
        context.commitOffset(42L, GROUP, TOPIC, 2, 200L, 0, 0L);
        context.commitOffset(42L, GROUP, TOPIC, 0, 100L, 0, 0L);
        context.offsetMetadataManager.onMetadataUpdate(removedImage());

        context.replayEndTransactionMarker(42L, result);
        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();
        assertEquals(List.of(tombstone(GROUP)), records);
        records.forEach(context::replay);

        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
        assertEquals(result == TransactionResult.COMMIT, context.hasOffset(GROUP, TOPIC, 0));
        assertTrue(context.offsetMetadataManager.cleanupDeletedPartitions().isEmpty());
    }

    @ParameterizedTest
    @EnumSource(TransactionResult.class)
    void aTransactionalOffsetReplayedAfterTheRemovalIsCleanedBeforeItsMarker(TransactionResult result) {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.offsetMetadataManager.onMetadataUpdate(removedImage());
        assertTrue(context.offsetMetadataManager.cleanupDeletedPartitions().isEmpty());

        // A position in the removed partition is committed after the cleanup of the removal has run.
        context.commitOffset(42L, GROUP, TOPIC, 2, 200L, 0, 0L);
        context.commitOffset(42L, GROUP, TOPIC, 0, 100L, 0, 0L);
        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();
        assertEquals(List.of(tombstone(GROUP)), records);
        records.forEach(context::replay);
        context.replayEndTransactionMarker(42L, result);

        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
        assertEquals(result == TransactionResult.COMMIT, context.hasOffset(GROUP, TOPIC, 0));
    }

    @Test
    void aRegularCommitReplayedAfterTheRemovalIsCleanedByTheNextCleanup() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(GROUP, TOPIC, 2, 20L, 0);
        context.offsetMetadataManager.onMetadataUpdate(removedImage());
        context.offsetMetadataManager.cleanupDeletedPartitions().forEach(context::replay);
        assertFalse(context.hasOffset(GROUP, TOPIC, 2));

        // Offsets do not have to wait for the offset retention to be removed.
        context.commitOffset(GROUP, TOPIC, 2, 30L, 0);
        context.commitOffset(GROUP, TOPIC, 1, 10L, 0);
        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();
        assertEquals(List.of(tombstone(GROUP)), records);
        records.forEach(context::replay);

        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
        assertEquals(10L, context.offsetMetadataManager.offset(GROUP, TOPIC, 1).committedOffset);
    }

    @Test
    void drainingAndReopeningKeepCommittedAndPendingOffsets() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(GROUP, TOPIC, 2, 20L, 0);
        context.commitOffset(42L, GROUP, TOPIC, 2, 200L, 0, 0L);
        MetadataImage drainingImage = PartitionChanges.on(original()).drain(TOPIC_ID, 2).image();
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(drainingImage));

        assertTrue(context.offsetMetadataManager.cleanupDeletedPartitions().isEmpty());
        context.offsetMetadataManager.onMetadataUpdate(
            PartitionChanges.on(drainingImage).reopen(TOPIC_ID, 2).coordinatorImage());

        assertTrue(context.offsetMetadataManager.cleanupDeletedPartitions().isEmpty());
        assertEquals(20L, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        context.replayEndTransactionMarker(42L, TransactionResult.COMMIT);
        assertEquals(200L, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
    }

    @Test
    void cleaningPendingOnlyOffsetsLeavesTheGroupWithoutOffsets() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(42L, GROUP, TOPIC, 2, 200L, 0, 0L);
        context.commitOffset(43L, GROUP, TOPIC, 2, 300L, 0, 0L);
        context.offsetMetadataManager.onMetadataUpdate(removedImage());
        assertFalse(context.groupHasNoOffsets(GROUP));

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();
        assertEquals(List.of(tombstone(GROUP)), records);
        // Generating a record is insufficient: a failed append must leave the transaction protected.
        assertFalse(context.groupHasNoOffsets(GROUP));
        records.forEach(context::replay);

        assertTrue(context.groupHasNoOffsets(GROUP));
        context.replayEndTransactionMarker(42L, TransactionResult.COMMIT);
        context.replayEndTransactionMarker(43L, TransactionResult.ABORT);
        assertTrue(context.groupHasNoOffsets(GROUP));
        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
    }

    @Test
    void failedAppendRollbackRestoresPendingTransactionsForTheRetry() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(GROUP, TOPIC, 2, 20L, 0);
        context.commitOffset(42L, GROUP, TOPIC, 2, 200L, 0, 0L);
        context.commitOffset(42L, GROUP, TOPIC, 0, 100L, 0, 0L);
        context.offsetMetadataManager.onMetadataUpdate(removedImage());
        long rollbackOffset = context.lastWrittenOffset;
        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();
        records.forEach(context::replay);
        assertFalse(context.hasOffset(GROUP, TOPIC, 2));

        context.snapshotRegistry.revertToSnapshot(rollbackOffset);

        assertEquals(20L, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        assertNotNull(context.offsetMetadataManager.pendingTransactionalOffset(42L, GROUP, TOPIC, 2));
        assertTrue(context.offsetMetadataManager.hasPendingTransactionalOffsets(GROUP, TOPIC, 2));
        assertEquals(records, context.offsetMetadataManager.cleanupDeletedPartitions());
        context.offsetMetadataManager.cleanupDeletedPartitions().forEach(context::replay);
        context.replayEndTransactionMarker(42L, TransactionResult.COMMIT);

        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
        assertEquals(100L, context.offsetMetadataManager.offset(GROUP, TOPIC, 0).committedOffset);
    }

    @ParameterizedTest
    @ValueSource(longs = {0L, 499L, 501L, Long.MAX_VALUE})
    void pendingOffsetOtherThanTheFinalOffsetIsRemoved(long pendingOffset) {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(42L, GROUP, TOPIC, 2, pendingOffset, 0, 0L);
        context.offsetMetadataManager.onMetadataUpdate(removedImage());

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();
        assertEquals(List.of(tombstone(GROUP)), records);
        records.forEach(context::replay);

        assertNull(context.offsetMetadataManager.pendingTransactionalOffset(42L, GROUP, TOPIC, 2));
        // The transaction cannot bring the offset back.
        context.replayEndTransactionMarker(42L, TransactionResult.COMMIT);
        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
        assertTrue(context.offsetMetadataManager.cleanupDeletedPartitions().isEmpty());
    }

    @Test
    void pendingOffsetEqualToTheFinalOffsetIsKeptAndBecomesTheCommittedOffset() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(42L, GROUP, TOPIC, 2, FINAL_OFFSET, 0, 0L);
        context.offsetMetadataManager.onMetadataUpdate(removedImage());

        assertTrue(context.offsetMetadataManager.cleanupDeletedPartitions().isEmpty());
        assertNotNull(context.offsetMetadataManager.pendingTransactionalOffset(42L, GROUP, TOPIC, 2));

        context.replayEndTransactionMarker(42L, TransactionResult.COMMIT);

        assertEquals(FINAL_OFFSET, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        assertTrue(context.offsetMetadataManager.cleanupDeletedPartitions().isEmpty());
    }

    @Test
    void pendingOffsetEqualToTheFinalOffsetIsDiscardedWhenItsTransactionAborts() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(42L, GROUP, TOPIC, 2, FINAL_OFFSET, 0, 0L);
        context.offsetMetadataManager.onMetadataUpdate(removedImage());
        assertTrue(context.offsetMetadataManager.cleanupDeletedPartitions().isEmpty());

        context.replayEndTransactionMarker(42L, TransactionResult.ABORT);

        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
        assertTrue(context.groupHasNoOffsets(GROUP));
        assertTrue(context.offsetMetadataManager.cleanupDeletedPartitions().isEmpty());
    }

    @Test
    void pendingOffsetsOfSeveralProducersAndGroups() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(42L, "behind", TOPIC, 2, FINAL_OFFSET - 1, 0, 0L);
        context.commitOffset(42L, "at-the-end", TOPIC, 2, FINAL_OFFSET, 0, 0L);
        context.commitOffset(43L, "beyond", TOPIC, 2, FINAL_OFFSET + 1, 0, 0L);
        context.commitOffset(43L, "retained", TOPIC, 1, FINAL_OFFSET - 1, 0, 0L);
        context.offsetMetadataManager.onMetadataUpdate(removedImage());

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();
        assertEquals(Set.of(tombstone("behind"), tombstone("beyond")), new HashSet<>(records));
        assertEquals(2, records.size());
        records.forEach(context::replay);
        context.replayEndTransactionMarker(42L, TransactionResult.COMMIT);
        context.replayEndTransactionMarker(43L, TransactionResult.COMMIT);

        assertFalse(context.hasOffset("behind", TOPIC, 2));
        assertFalse(context.hasOffset("beyond", TOPIC, 2));
        assertEquals(FINAL_OFFSET, context.offsetMetadataManager.offset("at-the-end", TOPIC, 2).committedOffset);
        assertEquals(FINAL_OFFSET - 1, context.offsetMetadataManager.offset("retained", TOPIC, 1).committedOffset);
        assertTrue(context.offsetMetadataManager.cleanupDeletedPartitions().isEmpty());
    }

    @Test
    void pendingFinalOffsetSurvivesTheCleanupOfAnEarlierCommittedOffset() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        // The group commits in transactions. Its last transaction, which records that it read the partition to
        // its end, is still open when the coordinator learns of the removal.
        context.commitOffset(GROUP, TOPIC, 2, 20L, 0);
        context.commitOffset(42L, GROUP, TOPIC, 2, FINAL_OFFSET, 0, 0L);
        context.offsetMetadataManager.onMetadataUpdate(removedImage());

        // A tombstone would remove the pending offset together with the committed one.
        context.offsetMetadataManager.cleanupDeletedPartitions().forEach(context::replay);
        context.replayEndTransactionMarker(42L, TransactionResult.COMMIT);

        assertEquals(FINAL_OFFSET, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        assertTrue(context.offsetMetadataManager.cleanupDeletedPartitions().isEmpty());
    }

    @Test
    void earlierCommittedOffsetIsCleanedOnceThePendingFinalOffsetIsAborted() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(GROUP, TOPIC, 2, 20L, 0);
        context.commitOffset(42L, GROUP, TOPIC, 2, FINAL_OFFSET, 0, 0L);
        context.offsetMetadataManager.onMetadataUpdate(removedImage());
        context.offsetMetadataManager.cleanupDeletedPartitions().forEach(context::replay);

        context.replayEndTransactionMarker(42L, TransactionResult.ABORT);

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();
        assertEquals(List.of(tombstone(GROUP)), records);
        records.forEach(context::replay);
        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
    }

    @ParameterizedTest
    @EnumSource(TransactionResult.class)
    void keptCommittedOffsetSurvivesTheCleanupOfAPendingOffset(TransactionResult result) {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(GROUP, TOPIC, 2, FINAL_OFFSET, 0);
        context.commitOffset(42L, GROUP, TOPIC, 2, 20L, 0, 0L);
        context.offsetMetadataManager.onMetadataUpdate(removedImage());

        context.offsetMetadataManager.cleanupDeletedPartitions().forEach(context::replay);
        context.replayEndTransactionMarker(42L, result);
        context.offsetMetadataManager.cleanupDeletedPartitions().forEach(context::replay);

        if (result == TransactionResult.ABORT) {
            // The group had read the partition to its end and the transaction changed nothing.
            assertEquals(FINAL_OFFSET, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        } else {
            // The committed transaction moved the group away from the end, to an offset of the removed data.
            assertFalse(context.hasOffset(GROUP, TOPIC, 2));
        }
        assertTrue(context.offsetMetadataManager.cleanupDeletedPartitions().isEmpty());
    }

    @Test
    void offsetsOfARecreatedIdAreServedAndNotCleaned() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.commitOffset(GROUP, TOPIC, 2, 20L, 0);
        context.commitOffset(GROUP, TOPIC, 0, 10L, 0);
        context.commitOffset(43L, "pending-only", TOPIC, 2, 300L, 0, 0L);
        // The coordinator never observed partition 2 as absent: it was removed and created again.
        context.offsetMetadataManager.onMetadataUpdate(recreatedImage());

        // The offset is below the start of the recreated partition. The consumer that fetches it is told by the
        // partition leader that it is out of range, as after retention.
        List<OffsetFetchResponseData.OffsetFetchResponseTopics> fetched = context.fetchOffsets(GROUP, List.of(
            new OffsetFetchRequestData.OffsetFetchRequestTopics().setName(TOPIC).setPartitionIndexes(List.of(0, 2))), Long.MAX_VALUE);
        assertEquals(10L, fetched.get(0).partitions().get(0).committedOffset());
        assertEquals(20L, fetched.get(0).partitions().get(1).committedOffset());
        assertEquals(Set.of(0, 2), new HashSet<>(context.fetchAllOffsets(GROUP, Long.MAX_VALUE).get(0).partitions().stream()
            .map(OffsetFetchResponseData.OffsetFetchResponsePartitions::partitionIndex).toList()));

        assertTrue(context.offsetMetadataManager.cleanupDeletedPartitions().isEmpty());
        assertEquals(20L, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        assertNotNull(context.offsetMetadataManager.pendingTransactionalOffset(43L, "pending-only", TOPIC, 2));
    }

    @Test
    void commitsForARecreatedIdAreAcceptedAndNotCleaned() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.offsetMetadataManager.onMetadataUpdate(recreatedImage());

        context.commitOffset(new OffsetCommitRequestData().setGroupId(GROUP).setTopics(List.of(
            new OffsetCommitRequestData.OffsetCommitRequestTopic().setName(TOPIC).setPartitions(List.of(
                new OffsetCommitRequestData.OffsetCommitRequestPartition().setPartitionIndex(2).setCommittedOffset(FINAL_OFFSET + 3),
                new OffsetCommitRequestData.OffsetCommitRequestPartition().setPartitionIndex(0).setCommittedOffset(7L))))));

        assertEquals(FINAL_OFFSET + 3, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        assertEquals(7L, context.offsetMetadataManager.offset(GROUP, TOPIC, 0).committedOffset);
        assertTrue(context.offsetMetadataManager.cleanupDeletedPartitions().isEmpty());
        assertEquals(FINAL_OFFSET + 3, context.fetchOffsets(GROUP, List.of(
            new OffsetFetchRequestData.OffsetFetchRequestTopics().setName(TOPIC).setPartitionIndexes(List.of(2))), Long.MAX_VALUE)
            .get(0).partitions().get(0).committedOffset());
    }

    private static MetadataImage original() {
        return new MetadataImageBuilder().addTopic(TOPIC_ID, TOPIC, 3).build();
    }

    private static CoordinatorMetadataImage removedImage() {
        return PartitionChanges.on(original()).remove(TOPIC_ID, 2, FINAL_OFFSET).coordinatorImage();
    }

    private static CoordinatorMetadataImage recreatedImage() {
        return PartitionChanges.on(original())
            .remove(TOPIC_ID, 2, FINAL_OFFSET)
            .recreate(TOPIC_ID, 2, RECREATED_START_LEADER_EPOCH, FINAL_OFFSET)
            .coordinatorImage();
    }

    private static CoordinatorRecord tombstone(String groupId) {
        return GroupCoordinatorRecordHelpers.newOffsetCommitTombstoneRecord(groupId, TOPIC, 2);
    }
}
