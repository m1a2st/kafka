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
import org.apache.kafka.common.message.OffsetCommitResponseData;
import org.apache.kafka.common.message.OffsetFetchRequestData;
import org.apache.kafka.common.message.TxnOffsetCommitRequestData;
import org.apache.kafka.common.message.TxnOffsetCommitResponseData;
import org.apache.kafka.common.network.ClientInformation;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.requests.RequestContext;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.TransactionResult;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataDelta;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetricsShard;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorResult;
import org.apache.kafka.coordinator.common.runtime.CoordinatorTimer;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.common.runtime.MockCoordinatorTimer;
import org.apache.kafka.coordinator.group.generated.OffsetCommitKey;
import org.apache.kafka.coordinator.group.generated.ShareGroupStatePartitionMetadataKey;
import org.apache.kafka.coordinator.group.metrics.GroupCoordinatorMetrics;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup.InitMapValue;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupBuilder;
import org.apache.kafka.image.MetadataImage;

import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.coordinator.group.GroupCoordinatorShard.DELETED_PARTITIONS_CLEANUP_KEY;
import static org.apache.kafka.coordinator.group.GroupCoordinatorShard.GROUP_EXPIRATION_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The cleanup of removed partitions as the group coordinator shard runs it: when it is loaded, on the first usable
 * metadata image, on the notifications of removed and recreated partitions, and with the periodic expiration.
 * The shard has real managers, so offsets and share-group initialization state are cleaned together.
 * <p>
 * The topic {@code foo} had four partitions; partition 3 was removed at the final offset 30 and partition 2 at
 * the final offset 20.
 */
public class GroupCoordinatorShardPartitionDeletionTest {
    private static final String GROUP = "group";
    private static final String SHARE_GROUP = "share-group";
    private static final String TOPIC = "foo";
    private static final String OTHER_TOPIC = "bar";
    private static final Uuid TOPIC_ID = new Uuid(3L, 5L);
    private static final Uuid OTHER_TOPIC_ID = new Uuid(7L, 9L);
    private static final long FINAL_OFFSET_2 = 20L;
    private static final long FINAL_OFFSET_3 = 30L;

    @Test
    public void testShardLoadedAfterTheRemovalCleansOffsetsAndShareState() {
        Fixture fixture = new Fixture();
        fixture.commitOffset(GROUP, TOPIC, 0, 10L);
        fixture.commitOffset(GROUP, TOPIC, 2, 5L);
        fixture.commitOffset(GROUP, TOPIC, 3, FINAL_OFFSET_3);
        fixture.commitOffset(GROUP, TOPIC, 7, 70L);
        fixture.commitOffset(GROUP, "absent-topic", 2, 30L);
        fixture.commitOffset(42L, GROUP, TOPIC, 2, 200L);
        fixture.commitOffset(43L, "pending-group", TOPIC, 2, 300L);
        fixture.initializeShareState(SHARE_GROUP, Set.of(0, 1, 2, 3));

        // No notification of the removal is delivered to a shard that was not loaded when it happened.
        fixture.shard.onLoaded(new KRaftCoordinatorMetadataImage(removedImage()));
        assertTrue(fixture.timer().contains(DELETED_PARTITIONS_CLEANUP_KEY));
        List<CoordinatorRecord> records = fixture.runCleanupTimer();

        assertEquals(Set.of(tombstone(GROUP, TOPIC, 2), tombstone("pending-group", TOPIC, 2)), offsetRecords(records));
        assertEquals(Set.of(SHARE_GROUP), shareStateGroups(records));
        assertEquals(3, records.size());
        assertFalse(fixture.hasOffset(GROUP, TOPIC, 2));
        assertNull(fixture.offsetMetadataManager.pendingTransactionalOffset(42L, GROUP, TOPIC, 2));
        assertNull(fixture.offsetMetadataManager.pendingTransactionalOffset(43L, "pending-group", TOPIC, 2));
        fixture.shard.replayEndTransactionMarker(42L, (short) 0, TransactionResult.COMMIT);
        fixture.shard.replayEndTransactionMarker(43L, (short) 0, TransactionResult.COMMIT);
        assertFalse(fixture.hasOffset(GROUP, TOPIC, 2));
        assertFalse(fixture.hasOffset("pending-group", TOPIC, 2));
        assertEquals(10L, fixture.offsetMetadataManager.offset(GROUP, TOPIC, 0).committedOffset);
        assertEquals(FINAL_OFFSET_3, fixture.offsetMetadataManager.offset(GROUP, TOPIC, 3).committedOffset);
        assertTrue(fixture.hasOffset(GROUP, TOPIC, 7));
        assertTrue(fixture.hasOffset(GROUP, "absent-topic", 2));
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1)), fixture.context.groupMetadataManager.initializedShareGroupPartitions(SHARE_GROUP));
        // The cleanup after a load runs once.
        assertFalse(fixture.timer().contains(DELETED_PARTITIONS_CLEANUP_KEY));
    }

    @Test
    public void testShardLoadedAfterRemovalAndRecreationInitializesShareStateAgainAndKeepsOffsets() {
        Fixture fixture = new Fixture();
        fixture.commitOffset(GROUP, TOPIC, 2, 5L);
        fixture.commitOffset("at-the-end", TOPIC, 2, FINAL_OFFSET_2);
        fixture.commitOffset(GROUP, TOPIC, 3, 5L);
        fixture.initializeShareState(SHARE_GROUP, Set.of(0, 1, 2, 3));

        fixture.shard.onLoaded(PartitionChanges.on(removedImage()).recreate(TOPIC_ID, 2, 6, FINAL_OFFSET_2).coordinatorImage());
        List<CoordinatorRecord> records = fixture.runCleanupTimer();

        // Partition 3 is still removed. Partition 2 exists again: its offsets stay, its share state is dropped
        // so that it is initialized again.
        assertEquals(Set.of(tombstone(GROUP, TOPIC, 3)), offsetRecords(records));
        assertEquals(Set.of(SHARE_GROUP), shareStateGroups(records));
        assertEquals(5L, fixture.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        assertEquals(FINAL_OFFSET_2, fixture.offsetMetadataManager.offset("at-the-end", TOPIC, 2).committedOffset);
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1)), fixture.context.groupMetadataManager.initializedShareGroupPartitions(SHARE_GROUP));
    }

    @Test
    public void testShardLoadedWithAnEmptyImageCleansUpOnTheFirstUsableImage() {
        Fixture fixture = new Fixture();
        fixture.commitOffset(GROUP, TOPIC, 2, 5L);
        fixture.initializeShareState(SHARE_GROUP, Set.of(0, 1, 2, 3));

        fixture.shard.onLoaded(CoordinatorMetadataImage.EMPTY);
        assertFalse(fixture.timer().contains(DELETED_PARTITIONS_CLEANUP_KEY));
        assertEquals(List.of(), fixture.runCleanupTimer());

        // Another empty image is still not usable.
        fixture.shard.onMetadataUpdate(CoordinatorMetadataImage.EMPTY.emptyDelta(), CoordinatorMetadataImage.EMPTY);
        assertFalse(fixture.timer().contains(DELETED_PARTITIONS_CLEANUP_KEY));
        assertTrue(fixture.hasOffset(GROUP, TOPIC, 2));

        fixture.update(removedImage());
        assertTrue(fixture.timer().contains(DELETED_PARTITIONS_CLEANUP_KEY));
        List<CoordinatorRecord> records = fixture.runCleanupTimer();

        assertEquals(Set.of(tombstone(GROUP, TOPIC, 2)), offsetRecords(records));
        assertEquals(Set.of(SHARE_GROUP), shareStateGroups(records));
        assertFalse(fixture.hasOffset(GROUP, TOPIC, 2));
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1)), fixture.context.groupMetadataManager.initializedShareGroupPartitions(SHARE_GROUP));
    }

    @Test
    public void testOnlyTheFirstUsableImageSchedulesTheCleanup() {
        Fixture fixture = new Fixture();
        fixture.shard.onLoaded(CoordinatorMetadataImage.EMPTY);
        fixture.update(original());
        assertTrue(fixture.timer().contains(DELETED_PARTITIONS_CLEANUP_KEY));
        assertEquals(List.of(), fixture.runCleanupTimer());

        // Later removals reach the shard through the notification of the service, not through the timer.
        fixture.update(removedImage());
        assertFalse(fixture.timer().contains(DELETED_PARTITIONS_CLEANUP_KEY));
    }

    @Test
    public void testShardLoadedWithAnImageWithoutRemovalsWritesNothing() {
        Fixture fixture = new Fixture();
        fixture.commitOffset(GROUP, TOPIC, 2, 5L);
        fixture.initializeShareState(SHARE_GROUP, Set.of(0, 1, 2, 3));

        fixture.shard.onLoaded(new KRaftCoordinatorMetadataImage(original()));

        assertTrue(fixture.timer().contains(DELETED_PARTITIONS_CLEANUP_KEY));
        assertEquals(List.of(), fixture.runCleanupTimer());
        assertTrue(fixture.hasOffset(GROUP, TOPIC, 2));
    }

    @Test
    public void testCleanupTimerGeneratesTheSameRecordsUntilTheyAreReplayed() {
        Fixture fixture = new Fixture();
        fixture.commitOffset(GROUP, TOPIC, 2, 5L);
        fixture.initializeShareState(SHARE_GROUP, Set.of(0, 1, 2, 3));
        fixture.shard.onLoaded(new KRaftCoordinatorMetadataImage(removedImage()));
        MockCoordinatorTimer.ScheduledTimeout<CoordinatorRecord> timeout = fixture.timer().timeout(DELETED_PARTITIONS_CLEANUP_KEY);

        // The runtime runs the operation again when the write of its records fails.
        List<CoordinatorRecord> first = timeout.operation().generateRecords().records();
        List<CoordinatorRecord> retried = timeout.operation().generateRecords().records();

        assertEquals(2, first.size());
        assertEquals(new HashSet<>(first), new HashSet<>(retried));
        assertTrue(fixture.hasOffset(GROUP, TOPIC, 2));
        retried.forEach(fixture::replay);
        assertEquals(List.of(), timeout.operation().generateRecords().records());
    }

    @Test
    public void testCleanupResultIsReplayedAndMayBeSplitAcrossBatches() {
        Fixture fixture = new Fixture();
        fixture.commitOffset(GROUP, TOPIC, 2, 5L);
        fixture.shard.onLoaded(new KRaftCoordinatorMetadataImage(removedImage()));

        CoordinatorResult<Void, CoordinatorRecord> timerResult =
            fixture.timer().timeout(DELETED_PARTITIONS_CLEANUP_KEY).operation().generateRecords();
        CoordinatorResult<Void, CoordinatorRecord> deletedResult = fixture.shard.onPartitionsDeleted(TOPIC, Set.of(2));
        CoordinatorResult<Void, CoordinatorRecord> recreatedResult = fixture.shard.onPartitionsRecreated(TOPIC_ID, Set.of(2));

        for (CoordinatorResult<Void, CoordinatorRecord> result : List.of(timerResult, deletedResult, recreatedResult)) {
            assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), result.records());
            assertTrue(result.replayRecords());
            // A removal may leave more tombstones than fit into one batch.
            assertFalse(result.isAtomic());
            assertNull(result.response());
        }
    }

    @Test
    public void testUnloadCancelsThePendingCleanup() {
        Fixture fixture = new Fixture();
        fixture.commitOffset(GROUP, TOPIC, 2, 5L);
        fixture.shard.onLoaded(new KRaftCoordinatorMetadataImage(removedImage()));
        assertTrue(fixture.timer().contains(DELETED_PARTITIONS_CLEANUP_KEY));

        fixture.shard.onUnloaded();

        assertFalse(fixture.timer().contains(DELETED_PARTITIONS_CLEANUP_KEY));
        assertFalse(fixture.timer().contains(GROUP_EXPIRATION_KEY));
        assertEquals(List.of(), fixture.runCleanupTimer());
    }

    @Test
    public void testUnloadStopsWaitingForTheFirstUsableImage() {
        Fixture fixture = new Fixture();
        fixture.shard.onLoaded(CoordinatorMetadataImage.EMPTY);

        fixture.shard.onUnloaded();
        fixture.update(removedImage());

        assertFalse(fixture.timer().contains(DELETED_PARTITIONS_CLEANUP_KEY));
    }

    @Test
    public void testReloadSchedulesTheCleanupAgain() {
        Fixture fixture = new Fixture();
        fixture.commitOffset(GROUP, TOPIC, 2, 5L);
        CoordinatorMetadataImage image = new KRaftCoordinatorMetadataImage(removedImage());
        fixture.shard.onLoaded(image);
        fixture.shard.onUnloaded();

        fixture.shard.onLoaded(image);

        assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), fixture.runCleanupTimer());
        assertFalse(fixture.hasOffset(GROUP, TOPIC, 2));
    }

    @Test
    public void testOnPartitionsDeletedCleansOffsetsAndShareState() {
        Fixture fixture = new Fixture();
        fixture.commitOffset(GROUP, TOPIC, 1, 5L);
        fixture.commitOffset(GROUP, TOPIC, 2, 5L);
        fixture.commitOffset(GROUP, TOPIC, 3, FINAL_OFFSET_3);
        fixture.commitOffset("other-group", TOPIC, 3, FINAL_OFFSET_3 + 1);
        fixture.commitOffset(42L, "pending-group", TOPIC, 3, FINAL_OFFSET_3 - 1);
        fixture.initializeShareState(SHARE_GROUP, Set.of(0, 1, 2, 3));
        fixture.initializeShareState("other-share-group", Set.of(0, 3));
        fixture.initializeShareState("unaffected-share-group", Set.of(0, 1));
        fixture.shard.onLoaded(new KRaftCoordinatorMetadataImage(original()));
        assertEquals(List.of(), fixture.runCleanupTimer());

        // The service updates the image of the shard and then notifies it of the removal.
        fixture.update(removedImage());
        assertTrue(fixture.hasOffset(GROUP, TOPIC, 2));
        List<CoordinatorRecord> records = fixture.shard.onPartitionsDeleted(TOPIC, Set.of(2, 3)).records();

        assertEquals(Set.of(
            tombstone(GROUP, TOPIC, 2),
            tombstone("other-group", TOPIC, 3),
            tombstone("pending-group", TOPIC, 3)
        ), offsetRecords(records));
        assertEquals(Set.of(SHARE_GROUP, "other-share-group"), shareStateGroups(records));
        assertEquals(5, records.size());
        records.forEach(fixture::replay);

        assertEquals(5L, fixture.offsetMetadataManager.offset(GROUP, TOPIC, 1).committedOffset);
        assertEquals(FINAL_OFFSET_3, fixture.offsetMetadataManager.offset(GROUP, TOPIC, 3).committedOffset);
        assertFalse(fixture.hasOffset(GROUP, TOPIC, 2));
        assertFalse(fixture.hasOffset("other-group", TOPIC, 3));
        assertFalse(fixture.hasOffset("pending-group", TOPIC, 3));
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1)), fixture.context.groupMetadataManager.initializedShareGroupPartitions(SHARE_GROUP));
        assertEquals(Map.of(TOPIC_ID, Set.of(0)), fixture.context.groupMetadataManager.initializedShareGroupPartitions("other-share-group"));
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1)), fixture.context.groupMetadataManager.initializedShareGroupPartitions("unaffected-share-group"));

        // Running the cleanup again writes nothing.
        assertEquals(List.of(), fixture.shard.onPartitionsDeleted(TOPIC, Set.of(2, 3)).records());
        assertEquals(List.of(), fixture.shard.onPartitionsRecreated(TOPIC_ID, Set.of(2)).records());
    }

    @Test
    public void testOnPartitionsDeletedCleansWhatTheImageListsAndNothingElse() {
        MetadataImage image = PartitionChanges.on(removedImage()).remove(OTHER_TOPIC_ID, 2, 9L).image();
        Fixture fixture = new Fixture();
        fixture.commitOffset(GROUP, TOPIC, 1, 5L);
        fixture.commitOffset(GROUP, TOPIC, 2, 5L);
        fixture.commitOffset(GROUP, TOPIC, 3, 5L);
        fixture.commitOffset(GROUP, OTHER_TOPIC, 2, 5L);
        fixture.shard.onLoaded(new KRaftCoordinatorMetadataImage(original()));
        fixture.runCleanupTimer();

        // The image of the shard does not list a removal yet: the notification alone removes nothing.
        assertEquals(List.of(), fixture.shard.onPartitionsDeleted(TOPIC, Set.of(1, 2, 3)).records());

        // The cleanup follows the image, so it also covers removals that a lost notification named.
        fixture.update(image);
        List<CoordinatorRecord> records = fixture.shard.onPartitionsDeleted(TOPIC, Set.of(3)).records();

        assertEquals(Set.of(
            tombstone(GROUP, TOPIC, 2),
            tombstone(GROUP, TOPIC, 3),
            tombstone(GROUP, OTHER_TOPIC, 2)
        ), new HashSet<>(records));
        assertEquals(3, records.size());
    }

    @Test
    public void testOnPartitionsRecreatedDropsShareStateAndKeepsOffsets() {
        Fixture fixture = new Fixture();
        fixture.commitOffset(GROUP, TOPIC, 2, 5L);
        fixture.commitOffset("at-the-end", TOPIC, 2, FINAL_OFFSET_2);
        fixture.commitOffset(42L, "pending-group", TOPIC, 2, 7L);
        fixture.initializeShareState(SHARE_GROUP, Set.of(0, 1, 2));
        fixture.initializeShareState("unaffected-share-group", Set.of(0, 1));
        MetadataImage threePartitions = new MetadataImageBuilder().addTopic(TOPIC_ID, TOPIC, 3).build();
        fixture.shard.onLoaded(new KRaftCoordinatorMetadataImage(threePartitions));
        fixture.runCleanupTimer();

        // The shard sees one image before the removal and one after the recreation: no image lists the ID as
        // removed.
        fixture.update(PartitionChanges.on(threePartitions)
            .remove(TOPIC_ID, 2, FINAL_OFFSET_2)
            .recreate(TOPIC_ID, 2, 4, FINAL_OFFSET_2)
            .image());
        List<CoordinatorRecord> records = fixture.shard.onPartitionsRecreated(TOPIC_ID, Set.of(2)).records();

        assertEquals(Set.of(), offsetRecords(records));
        assertEquals(Set.of(SHARE_GROUP), shareStateGroups(records));
        assertEquals(1, records.size());
        records.forEach(fixture::replay);
        assertEquals(5L, fixture.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        assertEquals(FINAL_OFFSET_2, fixture.offsetMetadataManager.offset("at-the-end", TOPIC, 2).committedOffset);
        assertEquals(7L, fixture.offsetMetadataManager.pendingTransactionalOffset(42L, "pending-group", TOPIC, 2).committedOffset);
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1)), fixture.context.groupMetadataManager.initializedShareGroupPartitions(SHARE_GROUP));
        assertEquals(List.of(), fixture.shard.onPartitionsRecreated(TOPIC_ID, Set.of(2)).records());
    }

    @Test
    public void testOffsetCommitsFollowTheImageOfTheShard() {
        Fixture fixture = new Fixture();
        fixture.shard.onLoaded(new KRaftCoordinatorMetadataImage(original()));
        // While the partition exists, no offset is judged.
        assertEquals(Errors.NONE.code(), fixture.commitThroughShard(2, FINAL_OFFSET_2 + 100));
        assertEquals(Errors.NONE.code(), fixture.commitTransactionallyThroughShard(2, FINAL_OFFSET_2 + 100));

        fixture.update(removedImage());

        // An offset above the final offset cannot refer to the removed partition.
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code(), fixture.commitThroughShard(2, FINAL_OFFSET_2 + 1));
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code(), fixture.commitTransactionallyThroughShard(2, FINAL_OFFSET_2 + 1));
        // A position in the removed partition is accepted.
        assertEquals(Errors.NONE.code(), fixture.commitThroughShard(2, 7L));
        assertEquals(Errors.NONE.code(), fixture.commitTransactionallyThroughShard(2, 8L));
        assertEquals(Errors.NONE.code(), fixture.commitThroughShard(3, FINAL_OFFSET_3));
        assertEquals(Errors.NONE.code(), fixture.commitTransactionallyThroughShard(3, FINAL_OFFSET_3));
        assertEquals(Errors.NONE.code(), fixture.commitThroughShard(1, 1000L));

        fixture.update(PartitionChanges.on(removedImage()).recreate(TOPIC_ID, 2, 4, FINAL_OFFSET_2).image());

        assertEquals(Errors.NONE.code(), fixture.commitThroughShard(2, FINAL_OFFSET_2 + 1));
        assertEquals(Errors.NONE.code(), fixture.commitTransactionallyThroughShard(2, FINAL_OFFSET_2 + 2));
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code(), fixture.commitThroughShard(3, FINAL_OFFSET_3 + 1));
        assertEquals(Errors.NONE.code(), fixture.commitThroughShard(3, 7L));
    }

    @Test
    public void testOffsetCommitIsJudgedRightAfterALoadWithAnImageThatListsTheRemoval() {
        Fixture fixture = new Fixture();

        fixture.shard.onLoaded(new KRaftCoordinatorMetadataImage(removedImage()));

        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code(), fixture.commitThroughShard(2, FINAL_OFFSET_2 + 1));
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code(), fixture.commitTransactionallyThroughShard(3, FINAL_OFFSET_3 + 1));
        assertEquals(Errors.NONE.code(), fixture.commitThroughShard(2, FINAL_OFFSET_2));
        assertEquals(Errors.NONE.code(), fixture.commitTransactionallyThroughShard(3, FINAL_OFFSET_3 - 1));
    }

    @Test
    public void testOffsetAcceptedOnceTheIdExistsAgainIsNeverCleaned() {
        Fixture fixture = new Fixture();
        fixture.commitOffset(GROUP, TOPIC, 2, 5L);
        fixture.shard.onLoaded(new KRaftCoordinatorMetadataImage(removedImage()));
        fixture.runCleanupTimer();
        // The partition was created again and written to; this shard still sees the ID as removed.
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code(), fixture.commitThroughShard(2, FINAL_OFFSET_2 + 5));
        fixture.update(PartitionChanges.on(removedImage()).recreate(TOPIC_ID, 2, 4, FINAL_OFFSET_2).image());
        fixture.shard.onPartitionsRecreated(TOPIC_ID, Set.of(2)).records().forEach(fixture::replay);

        // The client retries the commit.
        assertEquals(Errors.NONE.code(), fixture.commitThroughShard(2, FINAL_OFFSET_2 + 5));

        assertEquals(List.of(), fixture.shard.onPartitionsDeleted(TOPIC, Set.of(3)).records());
        assertEquals(List.of(), fixture.shard.cleanupGroupMetadata().records());
        assertEquals(FINAL_OFFSET_2 + 5, fixture.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
    }

    @Test
    public void testOffsetAcceptedAfterTheCleanupRanIsRemovedByThePeriodicCleanup() {
        Fixture fixture = new Fixture();
        fixture.commitOffset(GROUP, TOPIC, 2, 5L);
        fixture.shard.onLoaded(new KRaftCoordinatorMetadataImage(removedImage()));
        // The cleanup of the removal has run.
        assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), fixture.runCleanupTimer());
        assertFalse(fixture.hasOffset(GROUP, TOPIC, 2));

        // Members that give the partitions up commit their positions afterwards: one behind the end of
        // partition 2, one at the end of partition 3, and one in a transaction.
        assertEquals(Errors.NONE.code(), fixture.commitThroughShard(2, 7L));
        assertEquals(Errors.NONE.code(), fixture.commitThroughShard(3, FINAL_OFFSET_3));
        assertEquals(Errors.NONE.code(), fixture.commitTransactionallyThroughShard(2, 8L));
        assertEquals(7L, fixture.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        // No notification follows, so nothing is scheduled for these offsets.
        assertFalse(fixture.timer().contains(DELETED_PARTITIONS_CLEANUP_KEY));

        // The periodic expiration includes the cleanup of removed partitions.
        List<CoordinatorRecord> records = fixture.shard.cleanupGroupMetadata().records();
        assertEquals(Set.of(tombstone(GROUP, TOPIC, 2), tombstone("txn-" + GROUP, TOPIC, 2)), offsetRecords(records));
        assertEquals(2, records.size());
        records.forEach(fixture::replay);

        assertFalse(fixture.hasOffset(GROUP, TOPIC, 2));
        assertFalse(fixture.hasOffset("txn-" + GROUP, TOPIC, 2));
        assertEquals(FINAL_OFFSET_3, fixture.offsetMetadataManager.offset(GROUP, TOPIC, 3).committedOffset);
        // The next cycle removes no further offset. It only expires the group that is left without any.
        assertEquals(Set.of(), offsetRecords(fixture.shard.cleanupGroupMetadata().records()));
        assertEquals(FINAL_OFFSET_3, fixture.offsetMetadataManager.offset(GROUP, TOPIC, 3).committedOffset);
    }

    @Test
    public void testOffsetAcceptedAfterTheCleanupRanIsRemovedByTheNextNotification() {
        MetadataImage otherRemoval = PartitionChanges.on(removedImage()).remove(OTHER_TOPIC_ID, 2, 9L).image();
        Fixture fixture = new Fixture();
        fixture.shard.onLoaded(new KRaftCoordinatorMetadataImage(removedImage()));
        fixture.runCleanupTimer();
        assertEquals(Errors.NONE.code(), fixture.commitThroughShard(2, 7L));

        // The removal of a partition of another topic runs the cleanup over everything that the image lists.
        fixture.update(otherRemoval);
        List<CoordinatorRecord> records = fixture.shard.onPartitionsDeleted(OTHER_TOPIC, Set.of(2)).records();

        assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), records);
    }

    @Test
    public void testKeptOffsetIsFetchedThroughTheShard() {
        Fixture fixture = new Fixture();
        fixture.commitOffset(GROUP, TOPIC, 2, FINAL_OFFSET_2);
        fixture.commitOffset(GROUP, TOPIC, 3, 5L);
        fixture.shard.onLoaded(new KRaftCoordinatorMetadataImage(removedImage()));
        fixture.runCleanupTimer();

        var response = fixture.shard.fetchOffsets(new OffsetFetchRequestData.OffsetFetchRequestGroup()
            .setGroupId(GROUP)
            .setTopics(List.of(new OffsetFetchRequestData.OffsetFetchRequestTopics().setName(TOPIC).setPartitionIndexes(List.of(2, 3)))),
            Long.MAX_VALUE);
        assertEquals(FINAL_OFFSET_2, response.topics().get(0).partitions().get(0).committedOffset());
        assertEquals(-1L, response.topics().get(0).partitions().get(1).committedOffset());

        var all = fixture.shard.fetchOffsets(new OffsetFetchRequestData.OffsetFetchRequestGroup().setGroupId(GROUP).setTopics(null),
            Long.MAX_VALUE);
        assertEquals(1, all.topics().size());
        assertEquals(1, all.topics().get(0).partitions().size());
        assertEquals(2, all.topics().get(0).partitions().get(0).partitionIndex());
        assertEquals(FINAL_OFFSET_2, all.topics().get(0).partitions().get(0).committedOffset());
    }

    @Test
    public void testPeriodicExpirationRetriesTheCleanupUntilItsRecordsAreReplayed() {
        Fixture fixture = new Fixture();
        fixture.commitOffset(GROUP, TOPIC, 0, 10L);
        fixture.commitOffset(GROUP, TOPIC, 2, 5L);
        fixture.initializeShareState(SHARE_GROUP, Set.of(0, 1, 2, 3));
        // Offsets of a subscribed topic never expire, so only the cleanup of removed partitions removes them.
        fixture.context.groupMetadataManager.getOrMaybeCreateClassicGroup(GROUP, true)
            .setSubscribedTopics(Optional.of(Set.of(TOPIC)));
        fixture.shard.onLoaded(new KRaftCoordinatorMetadataImage(original()));
        fixture.runCleanupTimer();
        fixture.update(removedImage());

        // The notification of the removal was lost or its write failed.
        List<CoordinatorRecord> records = fixture.shard.cleanupGroupMetadata().records();
        assertEquals(Set.of(tombstone(GROUP, TOPIC, 2)), offsetRecords(records));
        assertEquals(Set.of(SHARE_GROUP), shareStateGroups(records));
        assertTrue(fixture.hasOffset(GROUP, TOPIC, 2));
        assertEquals(new HashSet<>(records), new HashSet<>(fixture.shard.cleanupGroupMetadata().records()));

        records.forEach(fixture::replay);

        assertEquals(List.of(), fixture.shard.cleanupGroupMetadata().records());
        assertTrue(fixture.hasOffset(GROUP, TOPIC, 0));
        assertTrue(fixture.timer().contains(GROUP_EXPIRATION_KEY));
    }

    @Test
    public void testPeriodicExpirationWritesOneTombstoneForAnOffsetThatIsBothExpiredAndOfARemovedPartition() {
        Fixture fixture = new Fixture();
        // A simple group whose offsets expire with the retention time.
        fixture.commitOffset(GROUP, TOPIC, 2, 5L);
        fixture.commitOffset(GROUP, TOPIC, 3, FINAL_OFFSET_3);
        fixture.shard.onLoaded(new KRaftCoordinatorMetadataImage(original()));
        fixture.runCleanupTimer();
        fixture.update(removedImage());
        fixture.context.time.sleep(25 * 60 * 60 * 1000L);

        List<CoordinatorRecord> records = fixture.shard.cleanupGroupMetadata().records();

        // The kept offset of partition 3 expires under the existing rules.
        List<CoordinatorRecord> offsetTombstones = records.stream().filter(record -> record.key() instanceof OffsetCommitKey).toList();
        assertEquals(2, offsetTombstones.size());
        assertEquals(Set.of(tombstone(GROUP, TOPIC, 2), tombstone(GROUP, TOPIC, 3)), new HashSet<>(offsetTombstones));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCleanupAfterALoadIsScheduledWithoutDelayAndRetried() {
        CoordinatorTimer<CoordinatorRecord> timer = mock(CoordinatorTimer.class);
        GroupCoordinatorShard shard = new GroupCoordinatorShard(new LogContext(), mock(GroupMetadataManager.class),
            mock(OffsetMetadataManager.class), new MockTime(), timer,
            GroupCoordinatorConfigTest.createGroupCoordinatorConfig(4096, 60000L, 24 * 60),
            mock(GroupCoordinatorMetrics.class), mock(CoordinatorMetricsShard.class));

        shard.onLoaded(new KRaftCoordinatorMetadataImage(removedImage()));

        // The runtime runs the operation again when the write of its records fails.
        verify(timer, times(1)).schedule(eq(DELETED_PARTITIONS_CLEANUP_KEY), eq(0L), eq(TimeUnit.MILLISECONDS), eq(true), any());

        shard.onUnloaded();
        verify(timer, times(1)).cancel(DELETED_PARTITIONS_CLEANUP_KEY);
    }

    @Test
    public void testImageIsHandedToBothManagersOnLoadAndOnEveryUpdate() {
        GroupMetadataManager groupMetadataManager = mock(GroupMetadataManager.class);
        OffsetMetadataManager offsetMetadataManager = mock(OffsetMetadataManager.class);
        GroupCoordinatorShard shard = new GroupCoordinatorShard(new LogContext(), groupMetadataManager, offsetMetadataManager,
            new MockTime(), new MockCoordinatorTimer<>(new MockTime()),
            GroupCoordinatorConfigTest.createGroupCoordinatorConfig(4096, 60000L, 24 * 60),
            mock(GroupCoordinatorMetrics.class), mock(CoordinatorMetricsShard.class));
        CoordinatorMetadataImage loadedWith = new KRaftCoordinatorMetadataImage(original());
        PartitionChanges removal = PartitionChanges.on(original()).remove(TOPIC_ID, 3, FINAL_OFFSET_3);
        CoordinatorMetadataDelta delta = removal.coordinatorDelta();
        CoordinatorMetadataImage updatedTo = removal.coordinatorImage();

        shard.onLoaded(loadedWith);
        shard.onMetadataUpdate(delta, updatedTo);

        // Commits are judged and offsets are cleaned against the same image as the groups.
        verify(offsetMetadataManager, times(1)).onMetadataUpdate(loadedWith);
        verify(groupMetadataManager, times(1)).onMetadataUpdate(any(), eq(loadedWith));
        verify(offsetMetadataManager, times(1)).onMetadataUpdate(updatedTo);
        verify(groupMetadataManager, times(1)).onMetadataUpdate(delta, updatedTo);
    }

    @Test
    public void testCleanupAppendsTheShareStateRecordsToTheOffsetTombstones() {
        GroupMetadataManager groupMetadataManager = mock(GroupMetadataManager.class);
        OffsetMetadataManager offsetMetadataManager = mock(OffsetMetadataManager.class);
        GroupCoordinatorShard shard = new GroupCoordinatorShard(new LogContext(), groupMetadataManager, offsetMetadataManager,
            new MockTime(), new MockCoordinatorTimer<>(new MockTime()),
            GroupCoordinatorConfigTest.createGroupCoordinatorConfig(4096, 60000L, 24 * 60),
            mock(GroupCoordinatorMetrics.class), mock(CoordinatorMetricsShard.class));
        CoordinatorRecord shareState = GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(SHARE_GROUP,
            Map.of(), Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0, 1), 0L)), Map.of());
        when(offsetMetadataManager.cleanupDeletedPartitions()).thenReturn(List.of(tombstone(GROUP, TOPIC, 3), tombstone(GROUP, TOPIC, 2)));
        when(groupMetadataManager.cleanupDeletedShareGroupPartitions()).thenReturn(List.of(shareState));
        List<CoordinatorRecord> expected = List.of(tombstone(GROUP, TOPIC, 3), tombstone(GROUP, TOPIC, 2), shareState);

        assertEquals(expected, shard.onPartitionsDeleted(TOPIC, Set.of(2, 3)).records());
        assertEquals(expected, shard.onPartitionsRecreated(TOPIC_ID, Set.of(2)).records());
        assertEquals(expected, shard.cleanupGroupMetadata().records());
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

    private static Set<CoordinatorRecord> offsetRecords(List<CoordinatorRecord> records) {
        Set<CoordinatorRecord> offsetRecords = new HashSet<>();
        records.forEach(record -> {
            if (record.key() instanceof OffsetCommitKey) {
                assertTrue(offsetRecords.add(record), "Duplicate record " + record);
            }
        });
        return offsetRecords;
    }

    private static Set<String> shareStateGroups(List<CoordinatorRecord> records) {
        Set<String> groups = new HashSet<>();
        records.forEach(record -> {
            if (record.key() instanceof ShareGroupStatePartitionMetadataKey key) {
                assertTrue(groups.add(key.groupId()), "More than one record for the group " + key.groupId());
            }
        });
        return groups;
    }

    /**
     * A shard with real managers. Records are replayed through the shard, as the runtime replays them.
     */
    private static final class Fixture {
        private final GroupMetadataManagerTestContext context;
        private final OffsetMetadataManager offsetMetadataManager;
        private final GroupCoordinatorShard shard;
        private long nextOffset;

        private Fixture() {
            GroupCoordinatorConfig config = GroupCoordinatorConfigTest.createGroupCoordinatorConfig(4096, 60000L, 24 * 60);
            context = new GroupMetadataManagerTestContext.Builder()
                .withShareGroup(new ShareGroupBuilder(SHARE_GROUP, 10))
                .withShareGroup(new ShareGroupBuilder("other-share-group", 10))
                .withShareGroup(new ShareGroupBuilder("unaffected-share-group", 10))
                .build();
            offsetMetadataManager = new OffsetMetadataManager.Builder()
                .withTime(context.time)
                .withLogContext(new LogContext())
                .withSnapshotRegistry(context.snapshotRegistry)
                .withGroupMetadataManager(context.groupMetadataManager)
                .withGroupCoordinatorConfig(config)
                .withGroupCoordinatorMetricsShard(context.metrics)
                .build();
            shard = new GroupCoordinatorShard(new LogContext(), context.groupMetadataManager, offsetMetadataManager,
                context.time, context.timer, config, mock(GroupCoordinatorMetrics.class), context.metrics);
            nextOffset = context.lastWrittenOffset;
        }

        private MockCoordinatorTimer<CoordinatorRecord> timer() {
            return context.timer;
        }

        private void replay(CoordinatorRecord record) {
            replay(RecordBatch.NO_PRODUCER_ID, record);
        }

        private void replay(long producerId, CoordinatorRecord record) {
            shard.replay(nextOffset, producerId, (short) 0, record);
            nextOffset++;
            context.snapshotRegistry.idempotentCreateSnapshot(nextOffset);
        }

        private void commitOffset(String groupId, String topic, int partition, long offset) {
            commitOffset(RecordBatch.NO_PRODUCER_ID, groupId, topic, partition, offset);
        }

        private void commitOffset(long producerId, String groupId, String topic, int partition, long offset) {
            replay(producerId, GroupCoordinatorRecordHelpers.newOffsetCommitRecord(groupId, topic, partition,
                new OffsetAndMetadata(offset, OptionalInt.empty(), "", context.time.milliseconds(), OptionalLong.empty(), Uuid.ZERO_UUID)));
        }

        private void initializeShareState(String groupId, Set<Integer> partitions) {
            replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(groupId,
                Map.of(), Map.of(TOPIC_ID, new InitMapValue(TOPIC, partitions, 0L)), Map.of()));
        }

        private boolean hasOffset(String groupId, String topic, int partition) {
            return offsetMetadataManager.hasCommittedOffset(groupId, topic, partition) ||
                offsetMetadataManager.hasPendingTransactionalOffsets(groupId, topic, partition);
        }

        private void update(MetadataImage image) {
            CoordinatorMetadataImage coordinatorImage = new KRaftCoordinatorMetadataImage(image);
            shard.onMetadataUpdate(coordinatorImage.emptyDelta(), coordinatorImage);
        }

        /**
         * Runs the cleanup that the shard scheduled, if any, and replays its records.
         */
        private List<CoordinatorRecord> runCleanupTimer() {
            List<CoordinatorRecord> records = new ArrayList<>();
            context.timer.poll().forEach(timeout -> {
                assertEquals(DELETED_PARTITIONS_CLEANUP_KEY, timeout.key());
                records.addAll(timeout.result().records());
            });
            records.forEach(this::replay);
            return records;
        }

        private short commitThroughShard(int partition, long offset) {
            CoordinatorResult<OffsetCommitResponseData, CoordinatorRecord> result = shard.commitOffset(
                requestContext(ApiKeys.OFFSET_COMMIT),
                new OffsetCommitRequestData().setGroupId(GROUP).setTopics(List.of(
                    new OffsetCommitRequestData.OffsetCommitRequestTopic().setName(TOPIC).setTopicId(TOPIC_ID).setPartitions(List.of(
                        new OffsetCommitRequestData.OffsetCommitRequestPartition().setPartitionIndex(partition).setCommittedOffset(offset))))));
            result.records().forEach(this::replay);
            return result.response().topics().get(0).partitions().get(0).errorCode();
        }

        private short commitTransactionallyThroughShard(int partition, long offset) {
            CoordinatorResult<TxnOffsetCommitResponseData, CoordinatorRecord> result = shard.commitTransactionalOffset(
                requestContext(ApiKeys.TXN_OFFSET_COMMIT),
                new TxnOffsetCommitRequestData().setGroupId("txn-" + GROUP).setProducerId(99L).setTopics(List.of(
                    new TxnOffsetCommitRequestData.TxnOffsetCommitRequestTopic().setName(TOPIC).setTopicId(TOPIC_ID).setPartitions(List.of(
                        new TxnOffsetCommitRequestData.TxnOffsetCommitRequestPartition().setPartitionIndex(partition).setCommittedOffset(offset))))));
            result.records().forEach(record -> replay(99L, record));
            return result.response().topics().get(0).partitions().get(0).errorCode();
        }

        private static RequestContext requestContext(ApiKeys apiKey) {
            return new RequestContext(
                new RequestHeader(apiKey, apiKey.latestVersion(), "client", 0),
                "1",
                InetAddress.getLoopbackAddress(),
                KafkaPrincipal.ANONYMOUS,
                ListenerName.forSecurityProtocol(SecurityProtocol.PLAINTEXT),
                SecurityProtocol.PLAINTEXT,
                ClientInformation.EMPTY,
                false
            );
        }
    }
}
