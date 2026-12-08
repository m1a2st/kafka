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
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorResult;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRuntime;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataDelta;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.group.metrics.GroupCoordinatorMetrics;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.server.share.persister.NoOpStatePersister;
import org.apache.kafka.server.util.timer.MockTimer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.apache.kafka.coordinator.group.GroupConfigManagerTest.createConfigManager;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/**
 * The operations that the group coordinator service schedules on its shards when a metadata delta removes
 * partitions from a topic or creates removed partition IDs again.
 */
public class GroupCoordinatorServicePartitionDeletionTest {
    private static final String DELETED = "on-partitions-deleted";
    private static final String RECREATED = "on-partitions-recreated";
    private static final String TOPIC = "foo";
    private static final String OTHER_TOPIC = "bar";
    private static final Uuid TOPIC_ID = new Uuid(3L, 5L);
    private static final Uuid OTHER_TOPIC_ID = new Uuid(7L, 9L);

    private CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime;
    private GroupCoordinatorService service;

    @BeforeEach
    @SuppressWarnings("unchecked")
    public void setUp() {
        runtime = (CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord>) mock(CoordinatorRuntime.class);
        MockTimer timer = new MockTimer();
        service = new GroupCoordinatorService(
            new LogContext(),
            GroupCoordinatorConfigTest.createGroupCoordinatorConfig(4096, 600000L, 24),
            runtime,
            new GroupCoordinatorMetrics(),
            createConfigManager(),
            new NoOpStatePersister(),
            timer,
            null,
            Optional.empty(),
            timer.time()
        );
        service.startup(() -> 3);
    }

    @AfterEach
    public void tearDown() {
        service.shutdown();
    }

    @Test
    public void testRemovalSchedulesTheCleanupWithTheTopicNameAndTheRemovedIds() {
        PartitionChanges changes = PartitionChanges.on(original())
            .remove(TOPIC_ID, 3, 30L)
            .remove(TOPIC_ID, 2, 20L);

        service.onMetadataUpdate(changes.delta(), changes.image());

        GroupCoordinatorShard shard = runOn(scheduled(DELETED, 1).get(0));
        verify(shard).onPartitionsDeleted(TOPIC, Set.of(2, 3));
        verifyNoMoreInteractions(shard);
        assertEquals(List.of(), scheduled(RECREATED, 0));
    }

    @Test
    public void testShardsReceiveTheNewImageBeforeTheCleanupIsScheduled() {
        PartitionChanges changes = PartitionChanges.on(original()).remove(TOPIC_ID, 3, 30L);
        MetadataImage image = changes.image();

        service.onMetadataUpdate(changes.delta(), image);

        // The cleanup reads the image of the shard, so the image has to be there first.
        InOrder inOrder = inOrder(runtime);
        inOrder.verify(runtime).onMetadataUpdate(
            new KRaftCoordinatorMetadataDelta(changes.delta()), new KRaftCoordinatorMetadataImage(image));
        inOrder.verify(runtime).scheduleWriteAllOperation(eq(DELETED), any());
    }

    @Test
    public void testResultOfTheShardIsTheResultOfTheOperation() {
        PartitionChanges changes = PartitionChanges.on(original()).remove(TOPIC_ID, 3, 30L);
        service.onMetadataUpdate(changes.delta(), changes.image());
        GroupCoordinatorShard shard = mock(GroupCoordinatorShard.class);
        CoordinatorResult<Void, CoordinatorRecord> result = new CoordinatorResult<>(
            List.of(GroupCoordinatorRecordHelpers.newOffsetCommitTombstoneRecord("group", TOPIC, 3)), false);
        when(shard.onPartitionsDeleted(TOPIC, Set.of(3))).thenReturn(result);

        assertSame(result, scheduled(DELETED, 1).get(0).generateRecordsAndResult(shard));
    }

    @Test
    public void testRemovalsOfSeveralTopicsScheduleOneCleanupForEachTopic() {
        PartitionChanges changes = PartitionChanges.on(original())
            .remove(TOPIC_ID, 3, 30L)
            .remove(OTHER_TOPIC_ID, 2, 7L);

        service.onMetadataUpdate(changes.delta(), changes.image());

        GroupCoordinatorShard shard = mock(GroupCoordinatorShard.class);
        scheduled(DELETED, 2).forEach(operation -> operation.generateRecordsAndResult(shard));
        verify(shard).onPartitionsDeleted(TOPIC, Set.of(3));
        verify(shard).onPartitionsDeleted(OTHER_TOPIC, Set.of(2));
        verifyNoMoreInteractions(shard);
    }

    @Test
    public void testIdRemovedAndCreatedAgainInOneDeltaSchedulesTheRecreationOnly() {
        PartitionChanges changes = PartitionChanges.on(original())
            .remove(TOPIC_ID, 3, 30L)
            .recreate(TOPIC_ID, 3, 4, 30L);

        service.onMetadataUpdate(changes.delta(), changes.image());

        assertEquals(List.of(), scheduled(DELETED, 0));
        GroupCoordinatorShard shard = runOn(scheduled(RECREATED, 1).get(0));
        verify(shard).onPartitionsRecreated(TOPIC_ID, Set.of(3));
        verifyNoMoreInteractions(shard);
    }

    @Test
    public void testRemovalAndRecreationOfDifferentIdsScheduleBothOperations() {
        // 4 -> 2 -> 3 within one delta: partition 3 stays removed, partition 2 exists again.
        PartitionChanges changes = PartitionChanges.on(original())
            .remove(TOPIC_ID, 3, 30L)
            .remove(TOPIC_ID, 2, 20L)
            .recreate(TOPIC_ID, 2, 4, 20L);

        service.onMetadataUpdate(changes.delta(), changes.image());

        GroupCoordinatorShard shard = mock(GroupCoordinatorShard.class);
        scheduled(DELETED, 1).get(0).generateRecordsAndResult(shard);
        scheduled(RECREATED, 1).get(0).generateRecordsAndResult(shard);
        verify(shard).onPartitionsDeleted(TOPIC, Set.of(3));
        verify(shard).onPartitionsRecreated(TOPIC_ID, Set.of(2));
        verifyNoMoreInteractions(shard);
    }

    @Test
    public void testRecreationInALaterDeltaIsNotAnnouncedAsARecreation() {
        MetadataImage removed = PartitionChanges.on(original()).remove(TOPIC_ID, 3, 30L).image();
        PartitionChanges changes = PartitionChanges.on(removed).recreate(TOPIC_ID, 3, 4, 30L);

        // The shards saw the ID as removed and cleaned its state then. The partition is new to them now.
        service.onMetadataUpdate(changes.delta(), changes.image());

        verify(runtime, never()).scheduleWriteAllOperation(anyString(), any());
    }

    @Test
    public void testPartitionWithAnotherStartLeaderEpochIsAnnouncedAsRecreated() {
        // A delta that skips over the removal and the recreation, as a delta built from a snapshot does: the
        // partition is present before and after, with another start leader epoch.
        PartitionChanges changes = PartitionChanges.on(original()).recreate(TOPIC_ID, 3, 4, 30L);

        service.onMetadataUpdate(changes.delta(), changes.image());

        assertEquals(List.of(), scheduled(DELETED, 0));
        GroupCoordinatorShard shard = runOn(scheduled(RECREATED, 1).get(0));
        verify(shard).onPartitionsRecreated(TOPIC_ID, Set.of(3));
    }

    @Test
    public void testOtherPartitionChangesScheduleNothing() {
        PartitionChanges changes = PartitionChanges.on(original())
            // Draining and reopening retain the partition.
            .drain(TOPIC_ID, 3)
            .drain(TOPIC_ID, 2)
            .reopen(TOPIC_ID, 2)
            // A partition that the topic never had.
            .create(OTHER_TOPIC_ID, 3)
            .createTopic(new Uuid(11L, 13L), "new-topic", 2);
        changes.delta().replay(new PartitionChangeRecord().setTopicId(TOPIC_ID).setPartitionId(0).setLeader(1));
        // The registration of an existing partition is written again without another start leader epoch.
        changes.delta().replay(new PartitionRecord().setTopicId(TOPIC_ID).setPartitionId(1).setReplicas(List.of(1, 2)).setLeaderEpoch(3));

        service.onMetadataUpdate(changes.delta(), changes.image());

        verify(runtime, never()).scheduleWriteAllOperation(anyString(), any());
    }

    @Test
    public void testDeltaWithoutTopicChangesSchedulesNothing() {
        PartitionChanges changes = PartitionChanges.on(original());

        service.onMetadataUpdate(changes.delta(), changes.image());

        verify(runtime, never()).scheduleWriteAllOperation(anyString(), any());
    }

    @Test
    public void testTopicDeletionIsNotHandledAsPartitionRemoval() {
        PartitionChanges changes = PartitionChanges.on(original())
            .remove(TOPIC_ID, 3, 30L)
            .deleteTopic(TOPIC_ID);

        service.onMetadataUpdate(changes.delta(), changes.image());

        // The offsets and the share state of a deleted topic are removed by the operations of topic deletion.
        verify(runtime, times(1)).scheduleWriteAllOperation(eq("on-topics-deleted"), any());
        verify(runtime, times(1)).scheduleWriteAllOperation(eq("maybe-cleanup-share-group-state"), any());
        verify(runtime, never()).scheduleWriteAllOperation(eq(DELETED), any());
        verify(runtime, never()).scheduleWriteAllOperation(eq(RECREATED), any());
    }

    @Test
    public void testFailedCleanupDoesNotFailTheMetadataUpdate() {
        when(runtime.scheduleWriteAllOperation(eq(DELETED), any())).thenReturn(List.of(
            CompletableFuture.completedFuture(null),
            CompletableFuture.failedFuture(Errors.COORDINATOR_LOAD_IN_PROGRESS.exception()),
            CompletableFuture.failedFuture(new IllegalStateException("write failed"))));
        when(runtime.scheduleWriteAllOperation(eq(RECREATED), any())).thenReturn(List.of(
            CompletableFuture.failedFuture(Errors.NOT_COORDINATOR.exception())));
        PartitionChanges changes = PartitionChanges.on(original())
            .remove(TOPIC_ID, 3, 30L)
            .remove(TOPIC_ID, 2, 20L)
            .recreate(TOPIC_ID, 2, 4, 20L);

        // The shards retry on their own: when they are loaded and with their periodic expiration.
        assertDoesNotThrow(() -> service.onMetadataUpdate(changes.delta(), changes.image()));

        verify(runtime, times(1)).scheduleWriteAllOperation(eq(DELETED), any());
        verify(runtime, times(1)).scheduleWriteAllOperation(eq(RECREATED), any());
    }

    @Test
    public void testMetadataUpdateDoesNotWaitForTheCleanup() {
        when(runtime.scheduleWriteAllOperation(eq(DELETED), any())).thenReturn(List.of(
            new CompletableFuture<>(), new CompletableFuture<>(), new CompletableFuture<>()));
        PartitionChanges changes = PartitionChanges.on(original()).remove(TOPIC_ID, 3, 30L);

        // Returns although no shard has completed the write.
        service.onMetadataUpdate(changes.delta(), changes.image());

        verify(runtime, times(1)).scheduleWriteAllOperation(eq(DELETED), any());
    }

    private static MetadataImage original() {
        return new MetadataImageBuilder()
            .addTopic(TOPIC_ID, TOPIC, 4)
            .addTopic(OTHER_TOPIC_ID, OTHER_TOPIC, 3)
            .build();
    }

    @SuppressWarnings("unchecked")
    private List<CoordinatorRuntime.CoordinatorWriteOperation<GroupCoordinatorShard, Void, CoordinatorRecord>> scheduled(
        String name,
        int expectedCount
    ) {
        ArgumentCaptor<CoordinatorRuntime.CoordinatorWriteOperation<GroupCoordinatorShard, Void, CoordinatorRecord>> captor =
            ArgumentCaptor.forClass(CoordinatorRuntime.CoordinatorWriteOperation.class);
        verify(runtime, atLeast(0)).scheduleWriteAllOperation(eq(name), captor.capture());
        assertEquals(expectedCount, captor.getAllValues().size(), "Operations scheduled as " + name);
        return captor.getAllValues();
    }

    private static GroupCoordinatorShard runOn(
        CoordinatorRuntime.CoordinatorWriteOperation<GroupCoordinatorShard, Void, CoordinatorRecord> operation
    ) {
        GroupCoordinatorShard shard = mock(GroupCoordinatorShard.class);
        operation.generateRecordsAndResult(shard);
        return shard;
    }
}
