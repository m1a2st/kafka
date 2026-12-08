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
import org.apache.kafka.common.message.AlterShareGroupOffsetsRequestData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.group.generated.ShareGroupStatePartitionMetadataKey;
import org.apache.kafka.coordinator.group.generated.ShareGroupStatePartitionMetadataValue;
import org.apache.kafka.coordinator.group.metrics.GroupCoordinatorMetrics;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup.InitMapValue;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup.ShareGroupStatePartitionMetadataInfo;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupBuilder;
import org.apache.kafka.image.MetadataImage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * The share-group initialization state of partitions that are removed from their topic, and of partitions whose
 * ID is removed and created again. The topic has three partitions. Unless a test says otherwise, the group is
 * initializing the partitions 1 and 2 and has initialized the partitions 0 and 2.
 */
class ShareInitializationPartitionCleanupTest {
    private static final String GROUP = "share-initialization-cleanup";
    private static final String TOPIC = "source";
    private static final String OTHER = "other-source";
    private static final Uuid TOPIC_ID = new Uuid(71L, 73L);
    private static final Uuid OTHER_ID = new Uuid(79L, 83L);
    private static final long FINAL_OFFSET = 40L;
    private static final int RECREATED_START_LEADER_EPOCH = 5;

    @Test
    void removalIsPersistedForBothInitializationSetsOnlyAfterReplay() {
        GroupMetadataManagerTestContext context = context();
        update(context, removed());

        List<CoordinatorRecord> records = context.groupMetadataManager.cleanupDeletedShareGroupPartitions();

        assertEquals(List.of(stateRecord(Set.of(1), Set.of(0))), records);
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 2)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
        assertEquals(records, context.groupMetadataManager.cleanupDeletedShareGroupPartitions());
        records.forEach(context::replay);
        assertEquals(Map.of(TOPIC_ID, Set.of(0)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
        ShareGroupStatePartitionMetadataInfo state = state(context, GROUP);
        assertEquals(Set.of(1), state.initializingTopics().get(TOPIC_ID).partitions());
        assertEquals(Set.of(OTHER_ID), state.deletingTopics());
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
    }

    @Test
    void recreationDropsOnlyTheRecreatedIdsFromBothInitializationSets() {
        GroupMetadataManagerTestContext context = context();
        // The partition was removed and created again without ever being observed as absent.
        update(context, recreated(RECREATED_START_LEADER_EPOCH));

        List<CoordinatorRecord> records = context.groupMetadataManager.cleanupDeletedShareGroupPartitions();

        assertEquals(List.of(stateRecord(Set.of(1), Set.of(0))), records);
        records.forEach(context::replay);
        assertEquals(Map.of(TOPIC_ID, Set.of(0)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
        ShareGroupStatePartitionMetadataInfo state = state(context, GROUP);
        assertEquals(Set.of(1), state.initializingTopics().get(TOPIC_ID).partitions());
        assertEquals(Set.of(OTHER_ID), state.deletingTopics());
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
    }

    @Test
    void recreationIsDetectedByAShardThatSawNeitherTheRemovalNorTheRecreation() {
        // The image with which the shard is loaded already has the recreated partition. The records of the
        // initialization state were written before the removal and carry no start leader epochs.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(recreated(RECREATED_START_LEADER_EPOCH)))
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();
        context.replay(stateRecord(Set.of(1, 2), Set.of(0, 2)));

        List<CoordinatorRecord> records = context.groupMetadataManager.cleanupDeletedShareGroupPartitions();

        assertEquals(List.of(stateRecord(Set.of(1), Set.of(0))), records);
        records.forEach(context::replay);
        assertEquals(Map.of(TOPIC_ID, Set.of(0)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
    }

    @Test
    void partitionInitializedSinceItsRecreationIsRetained() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(recreated(RECREATED_START_LEADER_EPOCH)))
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(2), 0L, Map.of(2, RECREATED_START_LEADER_EPOCH))),
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0, 2), 0L, Map.of(2, RECREATED_START_LEADER_EPOCH))),
            Map.of()));

        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 2)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
    }

    @Test
    void partitionRecreatedOnceMoreIsDroppedAgain() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(recreated(RECREATED_START_LEADER_EPOCH)))
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(),
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0, 1, 2), 0L, Map.of(2, RECREATED_START_LEADER_EPOCH))),
            Map.of()));
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());

        // Removed at leader epoch 8 and created again: the partition now starts at leader epoch 9.
        update(context, PartitionChanges.on(recreated(RECREATED_START_LEADER_EPOCH))
            .remove(TOPIC_ID, 2, FINAL_OFFSET + 10)
            .recreate(TOPIC_ID, 2, 9, FINAL_OFFSET + 10)
            .image());

        context.groupMetadataManager.cleanupDeletedShareGroupPartitions().forEach(context::replay);
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
    }

    @Test
    void recordedEpochAtOrAboveTheCurrentOneIsRetained() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(recreated(RECREATED_START_LEADER_EPOCH)))
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();
        // Only a current start leader epoch above the recorded one shows that the ID was created again since.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(),
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0, 2), 0L, Map.of(2, RECREATED_START_LEADER_EPOCH + 2))),
            Map.of()));

        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
    }

    @Test
    void removedAndRecreatedPartitionsAreDroppedByOneRecord() {
        MetadataImage original = new MetadataImageBuilder().addTopic(TOPIC_ID, TOPIC, 5).build();
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(original))
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(), Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0, 1, 2, 3, 4), 0L)), Map.of()));
        // 5 -> 2 -> 3: the partitions 3 and 4 stay removed, partition 2 exists again.
        update(context, PartitionChanges.on(original)
            .remove(TOPIC_ID, 4, 10L)
            .remove(TOPIC_ID, 3, 20L)
            .remove(TOPIC_ID, 2, 30L)
            .recreate(TOPIC_ID, 2, 3, 30L)
            .image());

        List<CoordinatorRecord> records = context.groupMetadataManager.cleanupDeletedShareGroupPartitions();

        assertEquals(1, records.size());
        records.forEach(context::replay);
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
    }

    @Test
    void topicIsDroppedFromTheStateWhenNoneOfItsPartitionsRemains() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(original()))
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(2), 0L)),
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0, 1), 0L), OTHER_ID, new InitMapValue(OTHER, Set.of(0), 0L)),
            Map.of()));
        update(context, removed());

        context.groupMetadataManager.cleanupDeletedShareGroupPartitions().forEach(context::replay);

        ShareGroupStatePartitionMetadataInfo state = state(context, GROUP);
        assertEquals(Map.of(), state.initializingTopics());
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1), OTHER_ID, Set.of(0)),
            context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
    }

    @Test
    void cleanupWritesOneRecordForEachAffectedGroup() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(original()))
            .withShareGroup(new ShareGroupBuilder("initialized", 10))
            .withShareGroup(new ShareGroupBuilder("initializing", 10))
            .withShareGroup(new ShareGroupBuilder("both", 10))
            .withShareGroup(new ShareGroupBuilder("retained-only", 10))
            .withShareGroup(new ShareGroupBuilder("other-topic", 10))
            .withShareGroup(new ShareGroupBuilder("without-state", 10))
            .build();
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord("initialized",
            Map.of(), Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0, 1, 2), 0L)), Map.of()));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord("initializing",
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(2), 0L)), Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0, 1), 0L)), Map.of()));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord("both",
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(1, 2), 0L)), Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0, 2), 0L)), Map.of()));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord("retained-only",
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(1), 0L)), Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0), 0L)), Map.of()));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord("other-topic",
            Map.of(), Map.of(OTHER_ID, new InitMapValue(OTHER, Set.of(0), 0L)), Map.of()));
        update(context, removed());

        List<CoordinatorRecord> records = context.groupMetadataManager.cleanupDeletedShareGroupPartitions();

        List<String> groups = new ArrayList<>();
        records.forEach(record -> groups.add(((ShareGroupStatePartitionMetadataKey) record.key()).groupId()));
        assertEquals(3, records.size());
        assertEquals(Set.of("initialized", "initializing", "both"), new HashSet<>(groups));
        records.forEach(context::replay);

        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1)), context.groupMetadataManager.initializedShareGroupPartitions("initialized"));
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1)), context.groupMetadataManager.initializedShareGroupPartitions("initializing"));
        assertEquals(Map.of(), state(context, "initializing").initializingTopics());
        assertEquals(Map.of(TOPIC_ID, Set.of(0)), context.groupMetadataManager.initializedShareGroupPartitions("both"));
        assertEquals(Set.of(1), state(context, "both").initializingTopics().get(TOPIC_ID).partitions());
        assertEquals(Map.of(TOPIC_ID, Set.of(0)), context.groupMetadataManager.initializedShareGroupPartitions("retained-only"));
        assertEquals(Map.of(OTHER_ID, Set.of(0)), context.groupMetadataManager.initializedShareGroupPartitions("other-topic"));
        assertNull(state(context, "without-state"));
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
    }

    @Test
    void cleanupKeepsTheStartLeaderEpochsOfTheRemainingPartitions() {
        MetadataImage original = new MetadataImageBuilder().addTopic(TOPIC_ID, TOPIC, 4).build();
        // Partition 1 was created again long ago and its state initialized since. Now partition 3 is removed.
        MetadataImage image = PartitionChanges.on(original)
            .remove(TOPIC_ID, 1, 11L)
            .recreate(TOPIC_ID, 1, 7, 11L)
            .remove(TOPIC_ID, 3, 33L)
            .image();
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(image))
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(), Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0, 1, 2, 3), 0L, Map.of(1, 7))), Map.of()));

        List<CoordinatorRecord> records = context.groupMetadataManager.cleanupDeletedShareGroupPartitions();

        assertEquals(1, records.size());
        ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo info =
            ((ShareGroupStatePartitionMetadataValue) records.get(0).value().message()).initializedTopics().get(0);
        assertEquals(Set.of(0, 1, 2), new HashSet<>(info.partitions()));
        assertEquals(7, info.partitionStartLeaderEpochs().get(info.partitions().indexOf(1)));
        records.forEach(context::replay);
        InitMapValue initialized = state(context, GROUP).initializedTopics().get(TOPIC_ID);
        assertEquals(Set.of(0, 1, 2), initialized.partitions());
        assertEquals(Map.of(1, 7), initialized.startLeaderEpochs());
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
    }

    @Test
    void rollbackLeavesInitializationCleanupEligibleForRetry() {
        GroupMetadataManagerTestContext context = context();
        update(context, removed());
        List<CoordinatorRecord> records = context.groupMetadataManager.cleanupDeletedShareGroupPartitions();
        long rollbackOffset = context.lastWrittenOffset;
        records.forEach(context::replay);

        context.snapshotRegistry.revertToSnapshot(rollbackOffset);

        assertEquals(Map.of(TOPIC_ID, Set.of(0, 2)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
        assertEquals(records, context.groupMetadataManager.cleanupDeletedShareGroupPartitions());
        records.forEach(context::replay);
        assertEquals(Map.of(TOPIC_ID, Set.of(0)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lateInitializationCannotRestoreRemovedIdsOrATopicOfAnotherId(boolean cleanupFirst) {
        GroupMetadataManagerTestContext context = context();
        update(context, removed());
        if (cleanupFirst) {
            context.groupMetadataManager.cleanupDeletedShareGroupPartitions().forEach(context::replay);
        }

        context.groupMetadataManager.initializeShareGroupState(GROUP,
            Map.of(TOPIC_ID, Set.of(1, 2), new Uuid(89L, 97L), Set.of(0)))
            .records().forEach(context::replay);

        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
        assertTrue(state(context, GROUP).initializingTopics().isEmpty());
        assertTrue(context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(TOPIC_ID, Set.of(2)))
            .records().isEmpty());
    }

    @Test
    void lateInitializationOfIdsOutsideTheTopicIsIgnored() {
        GroupMetadataManagerTestContext context = context();

        // The topic has the partitions 0 to 2.
        assertTrue(context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(TOPIC_ID, Set.of(-1, 3, 9)))
            .records().isEmpty());
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 2)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
    }

    @Test
    void lateInitializationOfARecreatedPartitionThatIsNoLongerTrackedIsNotRecorded() {
        GroupMetadataManagerTestContext context = context();
        update(context, recreated(RECREATED_START_LEADER_EPOCH));
        // The cleanup dropped the partition; no initialization has been requested for it since.
        context.groupMetadataManager.cleanupDeletedShareGroupPartitions().forEach(context::replay);
        assertEquals(Set.of(1), state(context, GROUP).initializingTopics().get(TOPIC_ID).partitions());

        // The completed initialization may be that of the removed data, whose state has been deleted.
        assertTrue(context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(TOPIC_ID, Set.of(2)))
            .records().isEmpty());
        assertEquals(Map.of(TOPIC_ID, Set.of(0)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));

        // A partition that was never created again is still recorded from the same callback.
        context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(TOPIC_ID, Set.of(1, 2)))
            .records().forEach(context::replay);
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
        assertTrue(state(context, GROUP).initializingTopics().isEmpty());
    }

    @Test
    void initializationOfAGroupWithoutStateRecordsOnlyPartitionsThatWereNeverCreatedAgain() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(recreated(RECREATED_START_LEADER_EPOCH)))
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();
        assertNull(state(context, GROUP));

        // The coordinator tracks no initialization, so it cannot tell for which partition 2 this one completed.
        context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(TOPIC_ID, Set.of(0, 2)))
            .records().forEach(context::replay);

        assertEquals(Map.of(TOPIC_ID, Set.of(0)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
        assertTrue(context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(TOPIC_ID, Set.of(2))).records().isEmpty());
    }

    @Test
    void initializationRequestedBeforeTheRecreationKeepsItsOlderEpochAndIsRepeated() {
        GroupMetadataManagerTestContext context = context();
        // The initialization of partition 2 was requested before the removal, at the start leader epoch 0. It
        // completes after the ID was created again and before the cleanup has run.
        update(context, recreated(RECREATED_START_LEADER_EPOCH));

        context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(TOPIC_ID, Set.of(2)))
            .records().forEach(context::replay);

        InitMapValue initialized = state(context, GROUP).initializedTopics().get(TOPIC_ID);
        assertEquals(Set.of(0, 2), initialized.partitions());
        assertEquals(0, initialized.startLeaderEpoch(2));
        assertEquals(Set.of(1), state(context, GROUP).initializingTopics().get(TOPIC_ID).partitions());

        // The recorded epoch is below the current one, so the next cleanup drops the partition again.
        context.groupMetadataManager.cleanupDeletedShareGroupPartitions().forEach(context::replay);
        assertEquals(Map.of(TOPIC_ID, Set.of(0)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
    }

    @Test
    void initializationRequestedAfterTheRecreationIsRecordedAtTheNewEpoch() {
        GroupMetadataManagerTestContext context = context();
        update(context, recreated(RECREATED_START_LEADER_EPOCH));
        context.groupMetadataManager.cleanupDeletedShareGroupPartitions().forEach(context::replay);

        // The group initializes the partition again and records the start leader epoch that it has now.
        Map<Uuid, InitMapValue> change = context.groupMetadataManager.subscribedTopicsChangeMap(GROUP, Set.of(TOPIC));
        assertEquals(Set.of(TOPIC_ID), change.keySet());
        assertEquals(Set.of(2), change.get(TOPIC_ID).partitions());
        assertEquals(Map.of(2, RECREATED_START_LEADER_EPOCH), change.get(TOPIC_ID).startLeaderEpochs());
        List<CoordinatorRecord> records = new ArrayList<>();
        context.groupMetadataManager.addInitializingTopicsRecords(GROUP, records, change);
        records.forEach(context::replay);
        InitMapValue initializing = state(context, GROUP).initializingTopics().get(TOPIC_ID);
        assertEquals(Set.of(1, 2), initializing.partitions());
        assertEquals(Map.of(2, RECREATED_START_LEADER_EPOCH), initializing.startLeaderEpochs());
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());

        context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(TOPIC_ID, Set.of(2)))
            .records().forEach(context::replay);

        InitMapValue initialized = state(context, GROUP).initializedTopics().get(TOPIC_ID);
        assertEquals(Set.of(0, 2), initialized.partitions());
        assertEquals(Map.of(2, RECREATED_START_LEADER_EPOCH), initialized.startLeaderEpochs());
        assertEquals(Set.of(1), state(context, GROUP).initializingTopics().get(TOPIC_ID).partitions());
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
    }

    @Test
    void firstInitializationOfAGroupRecordsTheEpochsOfRecreatedPartitions() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(recreated(RECREATED_START_LEADER_EPOCH)))
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();
        assertNull(state(context, GROUP));

        Map<Uuid, InitMapValue> change = context.groupMetadataManager.subscribedTopicsChangeMap(GROUP, Set.of(TOPIC));
        assertEquals(Set.of(0, 1, 2), change.get(TOPIC_ID).partitions());
        assertEquals(Map.of(2, RECREATED_START_LEADER_EPOCH), change.get(TOPIC_ID).startLeaderEpochs());
        List<CoordinatorRecord> records = new ArrayList<>();
        context.groupMetadataManager.addInitializingTopicsRecords(GROUP, records, change);
        records.forEach(context::replay);

        context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(TOPIC_ID, Set.of(0, 1, 2)))
            .records().forEach(context::replay);

        InitMapValue initialized = state(context, GROUP).initializedTopics().get(TOPIC_ID);
        assertEquals(Set.of(0, 1, 2), initialized.partitions());
        assertEquals(Map.of(2, RECREATED_START_LEADER_EPOCH), initialized.startLeaderEpochs());
        assertTrue(state(context, GROUP).initializingTopics().isEmpty());
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
    }

    @Test
    void initializationOfANeverRecreatedTopicRecordsNoEpochs() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(original()))
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();

        Map<Uuid, InitMapValue> change = context.groupMetadataManager.subscribedTopicsChangeMap(GROUP, Set.of(TOPIC));
        assertEquals(Map.of(), change.get(TOPIC_ID).startLeaderEpochs());
        List<CoordinatorRecord> records = new ArrayList<>();
        context.groupMetadataManager.addInitializingTopicsRecords(GROUP, records, change);

        ShareGroupStatePartitionMetadataValue value = (ShareGroupStatePartitionMetadataValue) records.get(0).value().message();
        assertEquals(List.of(), value.initializingTopics().get(0).partitionStartLeaderEpochs());
    }

    @Test
    void uninitializingKeepsTheEpochsOfTheRemainingPartitions() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(recreated(RECREATED_START_LEADER_EPOCH)))
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(1, 2), 0L, Map.of(2, RECREATED_START_LEADER_EPOCH))),
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0), 0L)),
            Map.of()));

        // The persister failed to initialize partition 1.
        context.groupMetadataManager.uninitializeShareGroupState(GROUP, Map.of(TOPIC_ID, Set.of(1)))
            .records().forEach(context::replay);

        InitMapValue initializing = state(context, GROUP).initializingTopics().get(TOPIC_ID);
        assertEquals(Set.of(2), initializing.partitions());
        assertEquals(Map.of(2, RECREATED_START_LEADER_EPOCH), initializing.startLeaderEpochs());
    }

    @Test
    void alteringTheOffsetsOfARecreatedPartitionRecordsItsStartLeaderEpoch() {
        // The group has no state for the topic yet. Its offsets are set before any member joins.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(recreated(RECREATED_START_LEADER_EPOCH)))
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();

        context.groupMetadataManager.alterShareGroupOffsets(GROUP, alterOffsets(Map.of(1, 7L, 2, FINAL_OFFSET + 5)))
            .records().forEach(context::replay);

        InitMapValue initializing = state(context, GROUP).initializingTopics().get(TOPIC_ID);
        assertEquals(Set.of(1, 2), initializing.partitions());
        assertEquals(Map.of(2, RECREATED_START_LEADER_EPOCH), initializing.startLeaderEpochs());

        // The persister initializes the state at the requested offsets.
        context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(TOPIC_ID, Set.of(1, 2)))
            .records().forEach(context::replay);

        InitMapValue initialized = state(context, GROUP).initializedTopics().get(TOPIC_ID);
        assertEquals(Set.of(1, 2), initialized.partitions());
        assertEquals(Map.of(2, RECREATED_START_LEADER_EPOCH), initialized.startLeaderEpochs());
        // The state is that of the partition as it exists now: a cleanup must not drop it, or the partition
        // would be initialized again and lose the offset that was just set.
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
    }

    @Test
    void alteringTheOffsetsOfAnInitializedRecreatedPartitionKeepsItsStartLeaderEpoch() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(recreated(RECREATED_START_LEADER_EPOCH)))
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(),
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0, 1, 2), 0L, Map.of(2, RECREATED_START_LEADER_EPOCH))),
            Map.of()));

        context.groupMetadataManager.alterShareGroupOffsets(GROUP, alterOffsets(Map.of(2, FINAL_OFFSET + 5)))
            .records().forEach(context::replay);
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
        context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(TOPIC_ID, Set.of(2)))
            .records().forEach(context::replay);

        InitMapValue initialized = state(context, GROUP).initializedTopics().get(TOPIC_ID);
        assertEquals(Set.of(0, 1, 2), initialized.partitions());
        assertEquals(Map.of(2, RECREATED_START_LEADER_EPOCH), initialized.startLeaderEpochs());
        assertTrue(state(context, GROUP).initializingTopics().isEmpty());
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
    }

    @Test
    void alteringTheOffsetsOfARemovedPartitionIsRejectedForThatPartition() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(removed()))
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();

        var result = context.groupMetadataManager.alterShareGroupOffsets(GROUP, alterOffsets(Map.of(1, 7L, 2, 9L)));
        result.records().forEach(context::replay);

        Map<Integer, Short> errors = new HashMap<>();
        result.response().getKey().responses().find(TOPIC).partitions()
            .forEach(partition -> errors.put(partition.partitionIndex(), partition.errorCode()));
        assertEquals(Map.of(1, Errors.NONE.code(), 2, Errors.UNKNOWN_TOPIC_OR_PARTITION.code()), errors);
        assertEquals(Set.of(1), state(context, GROUP).initializingTopics().get(TOPIC_ID).partitions());
    }

    @Test
    void emptyMetadataAndAnUnknownUuidAreNotDeletionEvidence() {
        GroupMetadataManagerTestContext context = context();
        context.groupMetadataManager.onMetadataUpdate(CoordinatorMetadataImage.EMPTY.emptyDelta(), CoordinatorMetadataImage.EMPTY);
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
        assertTrue(context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(TOPIC_ID, Set.of(1))).records().isEmpty());
        // A topic of the same name and another ID says nothing about the partitions of the topic that the state names.
        CoordinatorMetadataImage replaced = new MetadataImageBuilder().addTopic(new Uuid(101L, 103L), TOPIC, 1)
            .buildCoordinatorMetadataImage();
        context.groupMetadataManager.onMetadataUpdate(replaced.emptyDelta(), replaced);

        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 2)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
    }

    @Test
    void neverAllocatedIdsAreNotDeletionEvidence() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(original()))
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();
        // The state names an ID that the topic does not have and does not list as removed.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(7), 0L)),
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0, 8), 0L)), Map.of()));
        update(context, removed());

        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
    }

    @Test
    void retainedDrainingAndReopenedIdsCanStillCompleteInitialization() {
        GroupMetadataManagerTestContext context = context();
        MetadataImage draining = PartitionChanges.on(original()).drain(TOPIC_ID, 2).image();
        update(context, draining);
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
        context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(TOPIC_ID, Set.of(2)))
            .records().forEach(context::replay);
        update(context, PartitionChanges.on(draining).reopen(TOPIC_ID, 2).image());

        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 2)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
    }

    @Test
    void aLoadWithEmptyMetadataReconcilesAfterTheFirstUsableImage() {
        GroupMetadataManagerTestContext context = context();
        GroupCoordinatorShard shard = new GroupCoordinatorShard(new LogContext(), context.groupMetadataManager,
            mock(OffsetMetadataManager.class), context.time, context.timer,
            GroupCoordinatorConfigTest.createGroupCoordinatorConfig(4096, 60000L, 24),
            mock(GroupCoordinatorMetrics.class), context.metrics);
        shard.onLoaded(CoordinatorMetadataImage.EMPTY);
        context.sleep(0L);
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 2)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
        assertFalse(context.timer.contains(GroupCoordinatorShard.DELETED_PARTITIONS_CLEANUP_KEY));

        CoordinatorMetadataImage image = new KRaftCoordinatorMetadataImage(removed());
        shard.onMetadataUpdate(image.emptyDelta(), image);
        context.sleep(0L);

        assertEquals(Map.of(TOPIC_ID, Set.of(0)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
    }

    private static GroupMetadataManagerTestContext context() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(original()))
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();
        context.replay(stateRecord(Set.of(1, 2), Set.of(0, 2)));
        return context;
    }

    private static ShareGroupStatePartitionMetadataInfo state(GroupMetadataManagerTestContext context, String groupId) {
        return context.groupMetadataManager.shareGroupStatePartitionMetadata().get(groupId);
    }

    private static CoordinatorRecord stateRecord(Set<Integer> initializing, Set<Integer> initialized) {
        return GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, initializing, 0L)),
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, initialized, 0L)), Map.of(OTHER_ID, OTHER));
    }

    private static AlterShareGroupOffsetsRequestData.AlterShareGroupOffsetsRequestTopicCollection alterOffsets(Map<Integer, Long> offsets) {
        List<AlterShareGroupOffsetsRequestData.AlterShareGroupOffsetsRequestPartition> partitions = new ArrayList<>();
        offsets.forEach((partition, offset) -> partitions.add(
            new AlterShareGroupOffsetsRequestData.AlterShareGroupOffsetsRequestPartition().setPartitionIndex(partition).setStartOffset(offset)));
        return new AlterShareGroupOffsetsRequestData.AlterShareGroupOffsetsRequestTopicCollection(List.of(
            new AlterShareGroupOffsetsRequestData.AlterShareGroupOffsetsRequestTopic().setTopicName(TOPIC).setPartitions(partitions)
        ).iterator());
    }

    private static MetadataImage original() {
        return new MetadataImageBuilder().addTopic(TOPIC_ID, TOPIC, 3).addTopic(OTHER_ID, OTHER, 1).build();
    }

    private static MetadataImage removed() {
        return PartitionChanges.on(original()).remove(TOPIC_ID, 2, FINAL_OFFSET).image();
    }

    private static MetadataImage recreated(int startLeaderEpoch) {
        return PartitionChanges.on(original())
            .remove(TOPIC_ID, 2, FINAL_OFFSET)
            .recreate(TOPIC_ID, 2, startLeaderEpoch, FINAL_OFFSET)
            .image();
    }

    private static void update(GroupMetadataManagerTestContext context, MetadataImage image) {
        CoordinatorMetadataImage coordinatorImage = new KRaftCoordinatorMetadataImage(image);
        context.groupMetadataManager.onMetadataUpdate(coordinatorImage.emptyDelta(), coordinatorImage);
    }
}
