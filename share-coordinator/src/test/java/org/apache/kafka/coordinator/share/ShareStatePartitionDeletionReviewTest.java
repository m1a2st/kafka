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

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataDelta;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRuntime;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.common.runtime.MockCoordinatorTimer;
import org.apache.kafka.coordinator.common.runtime.PartitionWriter;
import org.apache.kafka.coordinator.share.generated.ShareSnapshotKey;
import org.apache.kafka.coordinator.share.metrics.ShareCoordinatorMetrics;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.server.share.SharePartitionKey;
import org.apache.kafka.server.util.MockTime;
import org.apache.kafka.server.util.timer.MockTimer;
import org.apache.kafka.timeline.SnapshotRegistry;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * The share coordinator service and a shard together: what the service schedules on its shards when a metadata
 * delta removes partitions or creates removed partition IDs again, and what that does to the state of the shard.
 */
class ShareStatePartitionDeletionReviewTest {
    private static final String CLEANUP = "on-partitions-deleted";
    private static final String GROUP = "share-state-deletion-review-group";
    private static final String TOPIC = "share-state-deletion-review-topic";
    private static final Uuid TOPIC_ID = new Uuid(17L, 19L);
    private static final SharePartitionKey REMOVED_KEY = SharePartitionKey.getInstance(GROUP, TOPIC_ID, 2);
    private static final SharePartitionKey RETAINED_KEY = SharePartitionKey.getInstance(GROUP, TOPIC_ID, 0);

    @Test
    void metadataRemovalMustReleaseShareStateAndItsLogPruningFence() {
        try (Harness context = new Harness()) {
            context.replayAt(1L, snapshot(2));
            context.replayAt(2L, snapshot(0));
            assertEquals(Optional.of(1L), context.shard.lastRedundantOffset().response());

            context.update(PartitionChanges.on(original()).remove(TOPIC_ID, 2, 40L));
            // Subsequent work on a retained partition must no longer be held back by the removed key.
            context.replayAt(100L, snapshot(0));

            assertEquals(Optional.of(100L), context.shard.lastRedundantOffset().response(),
                "Deleted share delivery state must not pin pruning of __share_group_state");
            assertNull(context.shard.getShareStateMapValue(REMOVED_KEY));
            assertNotNull(context.shard.getShareStateMapValue(RETAINED_KEY));
            verify(context.runtime, times(1)).scheduleWriteAllOperation(eq(CLEANUP), any());
        }
    }

    @Test
    void reloadedCoordinatorMustNotWriteFreshSnapshotsForRemovedPartitions() {
        try (Harness context = new Harness()) {
            context.replayAt(1L, snapshot(2));
            context.replayAt(2L, snapshot(0));
            context.shard.onUnloaded();
            context.shard.onLoaded(PartitionChanges.on(original()).remove(TOPIC_ID, 2, 40L).coordinatorImage());
            context.time.sleep(10001L);

            List<CoordinatorRecord> periodicRecords = context.shard.snapshotColdPartitions().records();

            assertFalse(periodicRecords.stream().anyMatch(record -> record.key() instanceof ShareSnapshotKey key
                && key.topicId().equals(TOPIC_ID) && key.partition() == 2 && record.value() != null),
                "A periodic job must not keep refreshing the state of a removed partition");
        }
    }

    @Test
    void recreationWithinOneDeltaReleasesTheStateOfTheRemovedData() {
        try (Harness context = new Harness()) {
            context.replayAt(1L, snapshot(2));
            context.replayAt(2L, snapshot(0));

            // No image ever lists the ID as removed: the shard has to recognize the old state by its leader epoch.
            context.update(PartitionChanges.on(original()).remove(TOPIC_ID, 2, 40L).recreate(TOPIC_ID, 2, 5, 40L));

            assertNull(context.shard.getShareStateMapValue(REMOVED_KEY));
            assertNotNull(context.shard.getShareStateMapValue(RETAINED_KEY));
            verify(context.runtime, times(1)).scheduleWriteAllOperation(eq(CLEANUP), any());
        }
    }

    @Test
    void partitionWithAnotherStartLeaderEpochReleasesTheStateOfTheRemovedData() {
        try (Harness context = new Harness()) {
            context.replayAt(1L, snapshot(2));
            context.replayAt(2L, snapshot(0));

            // A delta that skips over the removal and the recreation, as a delta built from a snapshot does.
            context.update(PartitionChanges.on(original()).recreate(TOPIC_ID, 2, 5, 40L));

            assertNull(context.shard.getShareStateMapValue(REMOVED_KEY));
            assertNotNull(context.shard.getShareStateMapValue(RETAINED_KEY));
        }
    }

    @Test
    void oneCleanupIsScheduledForADeltaThatChangesSeveralTopics() {
        try (Harness context = new Harness()) {
            Uuid otherTopicId = new Uuid(23L, 29L);
            MetadataImage twoTopics = new MetadataImageBuilder().addTopic(TOPIC_ID, TOPIC, 3).addTopic(otherTopicId, "other", 3).build();

            context.update(PartitionChanges.on(twoTopics)
                .remove(TOPIC_ID, 2, 40L)
                .remove(otherTopicId, 2, 7L)
                .remove(otherTopicId, 1, 5L)
                .recreate(otherTopicId, 1, 4, 5L));

            // The cleanup of a shard reads its image, which covers every topic.
            verify(context.runtime, times(1)).scheduleWriteAllOperation(eq(CLEANUP), any());
        }
    }

    @Test
    void otherPartitionChangesDoNotScheduleTheCleanup() {
        try (Harness context = new Harness()) {
            context.replayAt(1L, snapshot(2));

            // Draining and reopening retain the partition. Partition 3 is new to the topic.
            context.update(PartitionChanges.on(original()).drain(TOPIC_ID, 2).drain(TOPIC_ID, 1).reopen(TOPIC_ID, 1).create(TOPIC_ID, 3));
            context.update(PartitionChanges.on(original()));

            verify(context.runtime, never()).scheduleWriteAllOperation(eq(CLEANUP), any());
            assertNotNull(context.shard.getShareStateMapValue(REMOVED_KEY));
        }
    }

    @Test
    void recreationInALaterDeltaDoesNotScheduleAnotherCleanup() {
        try (Harness context = new Harness()) {
            context.replayAt(1L, snapshot(2));
            PartitionChanges removal = PartitionChanges.on(original()).remove(TOPIC_ID, 2, 40L);
            context.update(removal);
            assertNull(context.shard.getShareStateMapValue(REMOVED_KEY));

            // The state of the removed data was tombstoned with the removal. The partition is new to the shards now.
            context.update(PartitionChanges.on(removal.image()).recreate(TOPIC_ID, 2, 5, 40L));

            verify(context.runtime, times(1)).scheduleWriteAllOperation(eq(CLEANUP), any());
        }
    }

    @Test
    void topicDeletionIsHandledByItsOwnOperation() {
        try (Harness context = new Harness()) {
            context.replayAt(1L, snapshot(2));
            context.replayAt(2L, snapshot(0));

            context.update(PartitionChanges.on(original()).remove(TOPIC_ID, 2, 40L).deleteTopic(TOPIC_ID));

            verify(context.runtime, never()).scheduleWriteAllOperation(eq(CLEANUP), any());
            verify(context.runtime, times(1)).scheduleWriteAllOperation(eq("on-topics-deleted"), any());
            assertNull(context.shard.getShareStateMapValue(REMOVED_KEY));
            assertNull(context.shard.getShareStateMapValue(RETAINED_KEY));
        }
    }

    @Test
    void failedCleanupDoesNotFailTheMetadataUpdate() {
        try (Harness context = new Harness()) {
            context.replayAt(1L, snapshot(2));
            doReturn(List.of(
                CompletableFuture.failedFuture(Errors.COORDINATOR_LOAD_IN_PROGRESS.exception()),
                new CompletableFuture<>()
            )).when(context.runtime).scheduleWriteAllOperation(eq(CLEANUP), any());

            // The update neither fails nor waits. The shard cleans up again when it is loaded and with its
            // periodic snapshots of cold partitions.
            assertDoesNotThrow(() -> context.update(PartitionChanges.on(original()).remove(TOPIC_ID, 2, 40L)));

            assertNotNull(context.shard.getShareStateMapValue(REMOVED_KEY));
            context.time.sleep(10001L);
            assertEquals(List.of(ShareCoordinatorRecordHelpers.newShareStateTombstoneRecord(GROUP, TOPIC_ID, 2)),
                context.shard.snapshotColdPartitions().records().stream().filter(record -> record.value() == null).toList());
        }
    }

    private static MetadataImage original() {
        return new MetadataImageBuilder().addTopic(TOPIC_ID, TOPIC, 3).build();
    }

    private static CoordinatorRecord snapshot(int partition) {
        return ShareCoordinatorRecordHelpers.newShareSnapshotRecord(GROUP, TOPIC_ID, partition,
            new ShareGroupOffset.Builder().setSnapshotEpoch(0).setStateEpoch(0).setLeaderEpoch(1)
                .setStartOffset(5L).setStateBatches(List.of()).setCreateTimestamp(0L).setWriteTimestamp(0L).build());
    }

    /** Runs service callbacks against a real shard while replacing only asynchronous event dispatch. */
    private static final class Harness implements AutoCloseable {
        private final MockTime time = new MockTime();
        private final ShareCoordinatorMetrics metrics = new ShareCoordinatorMetrics();
        private final ShareCoordinatorShard shard;
        private final ShareCoordinatorService service;
        private final CoordinatorRuntime<ShareCoordinatorShard, CoordinatorRecord> runtime;
        private long nextOffset = 3L;

        @SuppressWarnings("unchecked")
        private Harness() {
            LogContext logContext = new LogContext();
            ShareCoordinatorConfig config = ShareCoordinatorTestConfig.testConfig();
            SnapshotRegistry registry = new SnapshotRegistry(logContext);
            shard = new ShareCoordinatorShard(logContext, config, metrics,
                metrics.newMetricsShard(registry, new TopicPartition(Topic.SHARE_GROUP_STATE_TOPIC_NAME, 0)), registry, time,
                new MockCoordinatorTimer<>(time));
            runtime = mock(CoordinatorRuntime.class);
            doAnswer(invocation -> {
                CoordinatorMetadataDelta delta = invocation.getArgument(0);
                CoordinatorMetadataImage image = invocation.getArgument(1);
                shard.onMetadataUpdate(delta, image);
                return null;
            }).when(runtime).onMetadataUpdate(any(), any());
            doAnswer(invocation -> {
                CoordinatorRuntime.CoordinatorWriteOperation<ShareCoordinatorShard, Object, CoordinatorRecord> operation =
                    invocation.getArgument(1);
                var result = operation.generateRecordsAndResult(shard);
                result.records().forEach(record -> replayAt(nextOffset++, record));
                return List.of(CompletableFuture.completedFuture(result.response()));
            }).when(runtime).scheduleWriteAllOperation(anyString(), any());
            service = new ShareCoordinatorService(logContext, config, runtime, metrics, time,
                new MockTimer(time), mock(PartitionWriter.class));
            service.startup(() -> 1);
            shard.onLoaded(new KRaftCoordinatorMetadataImage(original()));
        }

        private void update(PartitionChanges changes) {
            service.onMetadataUpdate(changes.delta(), changes.image());
        }

        private void replayAt(long offset, CoordinatorRecord record) {
            shard.replay(offset, -1L, (short) -1, record);
        }

        @Override
        public void close() {
            service.shutdown();
        }
    }
}
