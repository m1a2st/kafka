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
package org.apache.kafka.coordinator.share;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.InitializeShareGroupStateRequestData;
import org.apache.kafka.common.message.ReadShareGroupStateRequestData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetrics;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetricsShard;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorResult;
import org.apache.kafka.coordinator.common.runtime.CoordinatorTimer;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.common.runtime.MockCoordinatorTimer;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.server.share.SharePartitionKey;
import org.apache.kafka.timeline.SnapshotRegistry;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * The cleanup of share-group state of partitions that are removed from their topic. The topic has three
 * partitions; partition 2 is removed at the final offset 40.
 */
class SharePartitionCleanupTest {
    private static final String GROUP = "share-partition-cleanup";
    private static final String TOPIC = "source";
    private static final Uuid TOPIC_ID = new Uuid(107L, 109L);
    private static final SharePartitionKey REMOVED = SharePartitionKey.getInstance(GROUP, TOPIC_ID, 2);
    private static final SharePartitionKey RETAINED = SharePartitionKey.getInstance(GROUP, TOPIC_ID, 0);
    private static final long FINAL_OFFSET = 40L;

    @Test
    void deletionDoesNotChangeStateOrPruningUntilItsTombstoneReplays() {
        Fixture context = new Fixture();
        context.seed();
        context.update(removed());

        List<CoordinatorRecord> records = context.shard.cleanupDeletedPartitions().records();

        assertEquals(List.of(tombstone()), records);
        assertNotNull(context.shard.getShareStateMapValue(REMOVED));
        assertEquals(Optional.of(1L), context.shard.lastRedundantOffset().response());
        assertEquals(records, context.shard.cleanupDeletedPartitions().records());
        context.replay(3L, records.get(0));
        context.replay(100L, snapshot(TOPIC_ID, 0, 0L));
        assertNull(context.shard.getShareStateMapValue(REMOVED));
        assertNotNull(context.shard.getShareStateMapValue(RETAINED));
        assertEquals(Optional.of(100L), context.shard.lastRedundantOffset().response());
        assertTrue(context.shard.cleanupDeletedPartitions().records().isEmpty());
    }

    @Test
    void emptyImageDuringLoadDefersCleanupUntilMetadataArrives() {
        Fixture context = new Fixture();
        context.seed();
        context.shard.onLoaded(CoordinatorMetadataImage.EMPTY);
        assertTrue(context.timer.poll().isEmpty());
        assertNotNull(context.shard.getShareStateMapValue(REMOVED));

        context.update(removed());
        context.replayTimeouts(3L);

        assertNull(context.shard.getShareStateMapValue(REMOVED));
        assertNotNull(context.shard.getShareStateMapValue(RETAINED));
    }

    @Test
    void drainingUnknownAndNeverAllocatedIdsAreNotDeletionEvidence() {
        Fixture context = new Fixture();
        context.seed();
        context.replay(3L, snapshot(TOPIC_ID, 9, 0L));
        Uuid unknownId = new Uuid(113L, 127L);
        context.replay(4L, snapshot(unknownId, 2, 0L));
        MetadataImage draining = PartitionChanges.on(original()).drain(TOPIC_ID, 2).image();
        context.update(draining);
        assertTrue(context.shard.cleanupDeletedPartitions().records().isEmpty());
        context.update(PartitionChanges.on(draining).reopen(TOPIC_ID, 2).image());
        assertTrue(context.shard.cleanupDeletedPartitions().records().isEmpty());
        context.shard.onLoaded(CoordinatorMetadataImage.EMPTY);
        assertTrue(context.shard.cleanupDeletedPartitions().records().isEmpty());
        // A topic of the same name and another ID says nothing about the partitions of the topic that the state names.
        CoordinatorMetadataImage replaced = new MetadataImageBuilder().addTopic(new Uuid(131L, 137L), TOPIC, 1)
            .buildCoordinatorMetadataImage();
        context.shard.onMetadataUpdate(replaced.emptyDelta(), replaced);

        assertTrue(context.shard.cleanupDeletedPartitions().records().isEmpty());
        assertNotNull(context.shard.getShareStateMapValue(REMOVED));
    }

    @Test
    void stateOfIdsThatTheTopicNeverHadIsKeptWhenAnotherIdIsRemoved() {
        Fixture context = new Fixture();
        context.seed();
        context.replay(3L, snapshot(TOPIC_ID, 9, 0L));
        context.replay(4L, snapshot(TOPIC_ID, 3, 0L));
        context.update(removed());

        // Only the ID that the topic lists as removed is cleaned.
        assertEquals(List.of(tombstone()), context.shard.cleanupDeletedPartitions().records());
    }

    @Test
    void cleanupCoversEveryGroupTopicAndRemovedId() {
        Uuid otherTopicId = new Uuid(139L, 149L);
        MetadataImage image = PartitionChanges.on(new MetadataImageBuilder()
                .addTopic(TOPIC_ID, TOPIC, 4)
                .addTopic(otherTopicId, "other-source", 2)
                .build())
            .remove(TOPIC_ID, 3, 30L)
            .remove(TOPIC_ID, 2, 20L)
            .remove(otherTopicId, 1, 10L)
            .image();
        Fixture context = new Fixture();
        long offset = 1L;
        for (String group : List.of("group-a", "group-b")) {
            for (int partition = 0; partition < 4; partition++) {
                context.replay(offset++, snapshot(group, TOPIC_ID, partition, 1, 0L));
            }
            context.replay(offset++, snapshot(group, otherTopicId, 0, 1, 0L));
            context.replay(offset++, snapshot(group, otherTopicId, 1, 1, 0L));
        }
        context.update(image);

        CoordinatorResult<Void, CoordinatorRecord> result = context.shard.cleanupDeletedPartitions();

        assertEquals(Set.of(
            ShareCoordinatorRecordHelpers.newShareStateTombstoneRecord("group-a", TOPIC_ID, 2),
            ShareCoordinatorRecordHelpers.newShareStateTombstoneRecord("group-a", TOPIC_ID, 3),
            ShareCoordinatorRecordHelpers.newShareStateTombstoneRecord("group-a", otherTopicId, 1),
            ShareCoordinatorRecordHelpers.newShareStateTombstoneRecord("group-b", TOPIC_ID, 2),
            ShareCoordinatorRecordHelpers.newShareStateTombstoneRecord("group-b", TOPIC_ID, 3),
            ShareCoordinatorRecordHelpers.newShareStateTombstoneRecord("group-b", otherTopicId, 1)
        ), new HashSet<>(result.records()));
        assertEquals(6, result.records().size());
        // A removal may leave more tombstones than fit into one batch.
        assertFalse(result.isAtomic());
        assertTrue(result.replayRecords());

        for (CoordinatorRecord record : result.records()) {
            context.replay(offset++, record);
        }
        for (String group : List.of("group-a", "group-b")) {
            assertNotNull(context.shard.getShareStateMapValue(SharePartitionKey.getInstance(group, TOPIC_ID, 0)));
            assertNotNull(context.shard.getShareStateMapValue(SharePartitionKey.getInstance(group, TOPIC_ID, 1)));
            assertNull(context.shard.getShareStateMapValue(SharePartitionKey.getInstance(group, TOPIC_ID, 2)));
            assertNull(context.shard.getShareStateMapValue(SharePartitionKey.getInstance(group, TOPIC_ID, 3)));
            assertNotNull(context.shard.getShareStateMapValue(SharePartitionKey.getInstance(group, otherTopicId, 0)));
            assertNull(context.shard.getShareStateMapValue(SharePartitionKey.getInstance(group, otherTopicId, 1)));
        }
        assertTrue(context.shard.cleanupDeletedPartitions().records().isEmpty());
    }

    @Test
    void removedAndRecreatedIdsAreCleanedTogether() {
        // 4 -> 2 -> 3: partition 3 stays removed, partition 2 exists again and starts at leader epoch 5.
        MetadataImage image = PartitionChanges.on(new MetadataImageBuilder().addTopic(TOPIC_ID, TOPIC, 4).build())
            .remove(TOPIC_ID, 3, 30L)
            .remove(TOPIC_ID, 2, 20L)
            .recreate(TOPIC_ID, 2, RECREATED_START_LEADER_EPOCH, 20L)
            .image();
        Fixture context = new Fixture();
        context.seed();
        context.replay(3L, snapshot(TOPIC_ID, 3, 0L));
        context.replay(4L, snapshot(TOPIC_ID, 1, 0L));
        context.update(image);

        List<CoordinatorRecord> records = context.shard.cleanupDeletedPartitions().records();

        assertEquals(Set.of(tombstone(), ShareCoordinatorRecordHelpers.newShareStateTombstoneRecord(GROUP, TOPIC_ID, 3)),
            new HashSet<>(records));
        assertEquals(2, records.size());
    }

    @Test
    void topicDeletionIsLeftToItsOwnCleanup() {
        Fixture context = new Fixture();
        context.seed();
        context.update(PartitionChanges.on(removed()).deleteTopic(TOPIC_ID).image());

        // The image no longer has the topic, so it does not list removed partitions either.
        assertTrue(context.shard.cleanupDeletedPartitions().records().isEmpty());
        assertEquals(Set.of(tombstone(), ShareCoordinatorRecordHelpers.newShareStateTombstoneRecord(GROUP, TOPIC_ID, 0)),
            new HashSet<>(context.shard.maybeCleanupShareState(Set.of(TOPIC_ID)).records()));
    }

    @Test
    void allColdPartitionsStillProduceCleanupTombstones() {
        Fixture context = new Fixture();
        context.replay(1L, snapshot(TOPIC_ID, 2, 1L));
        context.replay(2L, snapshot(TOPIC_ID, 0, 1L));
        context.update(removed());

        assertEquals(List.of(tombstone()), context.shard.snapshotColdPartitions().records());
        assertNotNull(context.shard.getShareStateMapValue(REMOVED));
    }

    @Test
    void failedAppendRollbackRestoresTheStateAndRetryFence() {
        Fixture context = new Fixture();
        context.seed();
        context.update(removed());
        context.registry.idempotentCreateSnapshot(3L);
        context.replay(3L, context.shard.cleanupDeletedPartitions().records().get(0));
        assertNull(context.shard.getShareStateMapValue(REMOVED));

        context.registry.revertToSnapshot(3L);

        assertNotNull(context.shard.getShareStateMapValue(REMOVED));
        assertEquals(Optional.of(1L), context.shard.lastRedundantOffset().response());
        assertEquals(List.of(tombstone()), context.shard.snapshotColdPartitions().records().stream()
            .filter(record -> record.value() == null).toList());
        context.replay(4L, context.shard.cleanupDeletedPartitions().records().get(0));
        assertNull(context.shard.getShareStateMapValue(REMOVED));
    }

    @Test
    void unloadingCancelsCleanupAndReloadingSchedulesItAgain() {
        Fixture context = new Fixture();
        context.seed();
        CoordinatorMetadataImage image = new KRaftCoordinatorMetadataImage(removed());
        context.shard.onLoaded(image);
        context.shard.onUnloaded();
        assertTrue(context.timer.poll().isEmpty());
        assertNotNull(context.shard.getShareStateMapValue(REMOVED));

        context.shard.onLoaded(image);
        context.replayTimeouts(3L);

        assertNull(context.shard.getShareStateMapValue(REMOVED));
        assertNotNull(context.shard.getShareStateMapValue(RETAINED));
    }

    @Test
    void stateOfTheRemovedDataIsFencedAndCleanedAfterTheIdIsCreatedAgain() {
        Fixture context = new Fixture();
        context.seed();
        // The shard never observed partition 2 as absent: it was removed and created again.
        context.update(recreated());

        // The old state is neither readable nor writable for the partition that exists now.
        assertEquals(Errors.INVALID_REQUEST.code(), context.shard.readStateAndMaybeUpdateLeaderEpoch(
            new ReadShareGroupStateRequestData().setGroupId(GROUP).setTopics(List.of(
                new ReadShareGroupStateRequestData.ReadStateData().setTopicId(TOPIC_ID).setPartitions(List.of(
                    new ReadShareGroupStateRequestData.PartitionData().setPartition(2)
                        .setLeaderEpoch(RECREATED_START_LEADER_EPOCH)))))
        ).response().results().get(0).partitions().get(0).errorCode());

        List<CoordinatorRecord> records = context.shard.cleanupDeletedPartitions().records();
        assertEquals(List.of(tombstone()), records);
        context.replay(3L, records.get(0));
        assertNull(context.shard.getShareStateMapValue(REMOVED));
        assertNotNull(context.shard.getShareStateMapValue(RETAINED));

        // State that is initialized now is recorded at the start leader epoch of the partition and survives cleanup.
        List<CoordinatorRecord> initialized = context.shard.initializeState(GROUP, TOPIC_ID,
            new InitializeShareGroupStateRequestData.PartitionData().setPartition(2).setStateEpoch(1).setStartOffset(0L)
        ).records();
        assertEquals(1, initialized.size());
        context.replay(4L, initialized.get(0));
        assertEquals(RECREATED_START_LEADER_EPOCH, context.shard.getShareStateMapValue(REMOVED).leaderEpoch());
        assertTrue(context.shard.cleanupDeletedPartitions().records().isEmpty());
    }

    @Test
    void loadWithAnImageThatListsTheRemovalSchedulesTheCleanup() {
        Fixture context = new Fixture();
        context.seed();

        // No notification of the removal reaches a shard that was not loaded when it happened.
        context.shard.onLoaded(new KRaftCoordinatorMetadataImage(removed()));

        assertTrue(context.timer.contains(ShareCoordinatorShard.DELETED_PARTITIONS_CLEANUP_KEY));
        context.replayTimeouts(3L);
        assertNull(context.shard.getShareStateMapValue(REMOVED));
        assertNotNull(context.shard.getShareStateMapValue(RETAINED));
        // The cleanup after a load runs once.
        assertFalse(context.timer.contains(ShareCoordinatorShard.DELETED_PARTITIONS_CLEANUP_KEY));
    }

    @Test
    void loadAfterRemovalAndRecreationSchedulesTheCleanup() {
        Fixture context = new Fixture();
        context.seed();

        context.shard.onLoaded(new KRaftCoordinatorMetadataImage(recreated()));
        context.replayTimeouts(3L);

        assertNull(context.shard.getShareStateMapValue(REMOVED));
        assertNotNull(context.shard.getShareStateMapValue(RETAINED));
    }

    @Test
    void loadWithAnImageWithoutRemovalsWritesNothing() {
        Fixture context = new Fixture();
        context.seed();

        context.shard.onLoaded(new KRaftCoordinatorMetadataImage(original()));

        assertTrue(context.timer.contains(ShareCoordinatorShard.DELETED_PARTITIONS_CLEANUP_KEY));
        assertTrue(context.timer.poll().stream().allMatch(timeout -> timeout.result().records().isEmpty()));
        assertNotNull(context.shard.getShareStateMapValue(REMOVED));
    }

    @Test
    void onlyTheFirstUsableImageSchedulesTheCleanup() {
        Fixture context = new Fixture();
        context.seed();
        context.shard.onLoaded(CoordinatorMetadataImage.EMPTY);
        // Another empty image is still not usable.
        context.shard.onMetadataUpdate(CoordinatorMetadataImage.EMPTY.emptyDelta(), CoordinatorMetadataImage.EMPTY);
        assertFalse(context.timer.contains(ShareCoordinatorShard.DELETED_PARTITIONS_CLEANUP_KEY));

        context.update(original());
        assertTrue(context.timer.contains(ShareCoordinatorShard.DELETED_PARTITIONS_CLEANUP_KEY));
        context.replayTimeouts(3L);

        // Later removals reach the shard through the notification of the service, not through the timer.
        context.update(removed());
        assertFalse(context.timer.contains(ShareCoordinatorShard.DELETED_PARTITIONS_CLEANUP_KEY));
        assertNotNull(context.shard.getShareStateMapValue(REMOVED));
    }

    @Test
    void cleanupTimerGeneratesTheSameRecordsUntilTheyAreReplayed() {
        Fixture context = new Fixture();
        context.seed();
        context.shard.onLoaded(new KRaftCoordinatorMetadataImage(removed()));
        var timeout = context.timer.timeout(ShareCoordinatorShard.DELETED_PARTITIONS_CLEANUP_KEY);

        // The runtime runs the operation again when the write of its records fails.
        assertEquals(List.of(tombstone()), timeout.operation().generateRecords().records());
        assertEquals(List.of(tombstone()), timeout.operation().generateRecords().records());
        assertNotNull(context.shard.getShareStateMapValue(REMOVED));

        context.replay(3L, tombstone());
        assertTrue(timeout.operation().generateRecords().records().isEmpty());
    }

    @Test
    @SuppressWarnings("unchecked")
    void cleanupAfterALoadIsScheduledWithoutDelayAndRetried() {
        CoordinatorTimer<CoordinatorRecord> timer = mock(CoordinatorTimer.class);
        MockTime time = new MockTime();
        ShareCoordinatorShard shard = new ShareCoordinatorShard(new LogContext(), ShareCoordinatorTestConfig.testConfig(),
            mock(CoordinatorMetrics.class), mock(CoordinatorMetricsShard.class), new SnapshotRegistry(new LogContext()), time, timer);

        shard.onLoaded(new KRaftCoordinatorMetadataImage(removed()));

        // The runtime runs the operation again when the write of its records fails.
        verify(timer, times(1)).schedule(eq(ShareCoordinatorShard.DELETED_PARTITIONS_CLEANUP_KEY), eq(0L), eq(TimeUnit.MILLISECONDS), eq(true), any());

        shard.onUnloaded();
        verify(timer, times(1)).cancel(ShareCoordinatorShard.DELETED_PARTITIONS_CLEANUP_KEY);
    }

    @Test
    void unloadStopsWaitingForTheFirstUsableImage() {
        Fixture context = new Fixture();
        context.seed();
        context.shard.onLoaded(CoordinatorMetadataImage.EMPTY);

        context.shard.onUnloaded();
        context.update(removed());

        assertFalse(context.timer.contains(ShareCoordinatorShard.DELETED_PARTITIONS_CLEANUP_KEY));
    }

    private static final int RECREATED_START_LEADER_EPOCH = 5;

    private static MetadataImage recreated() {
        return PartitionChanges.on(removed()).recreate(TOPIC_ID, 2, RECREATED_START_LEADER_EPOCH, FINAL_OFFSET).image();
    }

    private static CoordinatorRecord tombstone() {
        return ShareCoordinatorRecordHelpers.newShareStateTombstoneRecord(GROUP, TOPIC_ID, 2);
    }

    private static CoordinatorRecord snapshot(Uuid topicId, int partition, long writeTimestamp) {
        return snapshot(GROUP, topicId, partition, 1, writeTimestamp);
    }

    private static CoordinatorRecord snapshot(String group, Uuid topicId, int partition, int leaderEpoch, long writeTimestamp) {
        return ShareCoordinatorRecordHelpers.newShareSnapshotRecord(group, topicId, partition,
            new ShareGroupOffset.Builder().setSnapshotEpoch(0).setStateEpoch(0).setLeaderEpoch(leaderEpoch)
                .setStartOffset(5L).setStateBatches(List.of()).setCreateTimestamp(0L).setWriteTimestamp(writeTimestamp).build());
    }

    private static MetadataImage original() {
        return new MetadataImageBuilder().addTopic(TOPIC_ID, TOPIC, 3).build();
    }

    private static MetadataImage removed() {
        return PartitionChanges.on(original()).remove(TOPIC_ID, 2, FINAL_OFFSET).image();
    }

    private static final class Fixture {
        private final MockTime time = new MockTime();
        private final SnapshotRegistry registry = new SnapshotRegistry(new LogContext());
        private final MockCoordinatorTimer<CoordinatorRecord> timer = new MockCoordinatorTimer<>(time);
        private final ShareCoordinatorShard shard = new ShareCoordinatorShard(new LogContext(), ShareCoordinatorTestConfig.testConfig(),
            mock(CoordinatorMetrics.class), mock(CoordinatorMetricsShard.class), registry, time, timer);

        private void seed() {
            replay(1L, snapshot(TOPIC_ID, 2, 0L));
            replay(2L, snapshot(TOPIC_ID, 0, 0L));
        }

        private void replay(long offset, CoordinatorRecord record) {
            registry.idempotentCreateSnapshot(offset);
            shard.replay(offset, -1L, (short) -1, record);
        }

        private void update(MetadataImage image) {
            CoordinatorMetadataImage coordinatorImage = new KRaftCoordinatorMetadataImage(image);
            shard.onMetadataUpdate(coordinatorImage.emptyDelta(), coordinatorImage);
        }

        private void replayTimeouts(long firstOffset) {
            long offset = firstOffset;
            for (var timeout : timer.poll()) {
                for (CoordinatorRecord record : timeout.result().records()) {
                    replay(offset++, record);
                }
            }
        }
    }
}
