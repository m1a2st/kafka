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
import org.apache.kafka.common.message.ShareGroupHeartbeatRequestData;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.group.assignor.SimpleAssignor;
import org.apache.kafka.coordinator.group.generated.ShareGroupStatePartitionMetadataKey;
import org.apache.kafka.coordinator.group.generated.ShareGroupStatePartitionMetadataValue;
import org.apache.kafka.coordinator.group.modern.MemberState;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup.InitMapValue;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupBuilder;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupMember;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.server.share.persister.InitializeShareGroupStateParameters;
import org.apache.kafka.server.share.persister.PartitionStateData;
import org.apache.kafka.server.share.persister.TopicData;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ADDRESS;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ID;
import static org.apache.kafka.coordinator.group.Utils.computeGroupHash;
import static org.apache.kafka.coordinator.group.Utils.computeTopicHash;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A share group with the simple assignor around the removal of the partitions 2 and 3 of a topic with four
 * partitions. The member is assigned all four partitions, and the share-group state of all four is initialized.
 */
class SharePartitionDeletionReviewTest {
    private static final String GROUP = "share-deletion-review-group";
    private static final String MEMBER = "share-deletion-review-member";
    private static final String TOPIC = "share-deletion-review-topic";

    @Test
    void realShareAssignmentMustRevokeDeletedIdsAndKeepEveryLivePartition() {
        Uuid topicId = new Uuid(0L, 16L);
        GroupMetadataManagerTestContext context = context(topicId);

        update(context, removed(topicId));
        context.shareGroupHeartbeat(heartbeat(10));

        assertEquals(Map.of(topicId, Set.of(0, 1)), group(context).targetAssignment().get(MEMBER).partitions());
        assertEquals(Map.of(topicId, Set.of(0, 1)), group(context).members().get(MEMBER).assignedPartitions());
    }

    @Test
    void aSettledShrinkMustNotTriggerAnotherRebalanceOnEveryHeartbeat() {
        Uuid topicId = new Uuid(0L, 2L);
        GroupMetadataManagerTestContext context = context(topicId);
        update(context, removed(topicId));
        var firstResponse = context.shareGroupHeartbeat(heartbeat(10)).response().getKey();
        assertEquals(Map.of(topicId, Set.of(0, 1)), group(context).targetAssignment().get(MEMBER).partitions());
        int settledEpoch = group(context).groupEpoch();

        context.time.sleep(1001L);
        context.shareGroupHeartbeat(heartbeat(firstResponse.memberEpoch()));

        assertEquals(settledEpoch, group(context).groupEpoch(),
            "A deleted initialized partition must not be treated as an unassigned live partition");
        assertFalse(context.groupMetadataManager.initializedAssignmentPending(group(context)));
    }

    @Test
    void shrinkSettlesTheSameWayOnceTheInitializationStateIsCleaned() {
        Uuid topicId = new Uuid(0L, 2L);
        GroupMetadataManagerTestContext context = context(topicId);
        update(context, removed(topicId));
        // The cleanup that the removal schedules has been written before the member heartbeats.
        context.groupMetadataManager.cleanupDeletedShareGroupPartitions().forEach(context::replay);
        assertEquals(Map.of(topicId, Set.of(0, 1)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));

        var firstResponse = context.shareGroupHeartbeat(heartbeat(10)).response();

        // No partition has to be initialized for the removal.
        assertEquals(Optional.empty(), firstResponse.getValue());
        assertEquals(Map.of(topicId, Set.of(0, 1)), group(context).targetAssignment().get(MEMBER).partitions());
        assertEquals(Map.of(topicId, Set.of(0, 1)), group(context).members().get(MEMBER).assignedPartitions());
        int settledEpoch = group(context).groupEpoch();
        context.time.sleep(1001L);
        var secondResponse = context.shareGroupHeartbeat(heartbeat(firstResponse.getKey().memberEpoch())).response();
        assertEquals(Optional.empty(), secondResponse.getValue());
        assertEquals(settledEpoch, group(context).groupEpoch());
        assertFalse(context.groupMetadataManager.initializedAssignmentPending(group(context)));
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
    }

    @Test
    void drainingPartitionsStayAssigned() {
        Uuid topicId = new Uuid(0L, 2L);
        GroupMetadataManagerTestContext context = context(topicId);
        int groupEpoch = group(context).groupEpoch();

        update(context, PartitionChanges.on(original(topicId)).drain(topicId, 3).drain(topicId, 2));
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());
        var response = context.shareGroupHeartbeat(heartbeat(10)).response();

        assertEquals(Optional.empty(), response.getValue());
        assertEquals(groupEpoch, group(context).groupEpoch());
        assertEquals(Map.of(topicId, Set.of(0, 1, 2, 3)), group(context).members().get(MEMBER).assignedPartitions());
    }

    @Test
    void recreatedPartitionIsInitializedAgainAndAssignedOnceItsStateIsInitialized() {
        Uuid topicId = new Uuid(0L, 2L);
        GroupMetadataManagerTestContext context = context(topicId);
        // Partition 3 stays removed. Partition 2 was removed and created again; it starts at leader epoch 5.
        update(context, PartitionChanges.on(removed(topicId).image()).recreate(topicId, 2, 5, 20L));
        context.groupMetadataManager.cleanupDeletedShareGroupPartitions().forEach(context::replay);
        assertEquals(Map.of(topicId, Set.of(0, 1)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));

        // The next heartbeat asks the persister to initialize the partition again and records, with the
        // partition that it is initializing, the start leader epoch that the partition has.
        var result = context.shareGroupHeartbeat(heartbeat(10));
        InitializeShareGroupStateParameters initialization = result.response().getValue().orElseThrow();
        assertEquals(GROUP, initialization.groupTopicPartitionData().groupId());
        assertEquals(1, initialization.groupTopicPartitionData().topicsData().size());
        TopicData<PartitionStateData> topicData = initialization.groupTopicPartitionData().topicsData().get(0);
        assertEquals(topicId, topicData.topicId());
        assertEquals(List.of(2), topicData.partitions().stream().map(PartitionStateData::partition).toList());
        ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo initializing = stateRecord(result.records()).initializingTopics().get(0);
        assertEquals(List.of(2), initializing.partitions());
        assertEquals(List.of(5), initializing.partitionStartLeaderEpochs());
        // The partition is not assigned before its state is initialized.
        assertEquals(Map.of(topicId, Set.of(0, 1)), group(context).targetAssignment().get(MEMBER).partitions());

        // The persister completes the initialization.
        context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(topicId, Set.of(2)))
            .records().forEach(context::replay);
        assertEquals(Map.of(topicId, Set.of(0, 1, 2)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
        assertEquals(5, context.groupMetadataManager.shareGroupStatePartitionMetadata().get(GROUP)
            .initializedTopics().get(topicId).startLeaderEpoch(2));
        assertTrue(context.groupMetadataManager.cleanupDeletedShareGroupPartitions().isEmpty());

        context.time.sleep(1001L);
        var next = context.shareGroupHeartbeat(heartbeat(group(context).members().get(MEMBER).memberEpoch()));

        assertEquals(Optional.empty(), next.response().getValue());
        assertEquals(Map.of(topicId, Set.of(0, 1, 2)), group(context).targetAssignment().get(MEMBER).partitions());
        assertEquals(Map.of(topicId, Set.of(0, 1, 2)), group(context).members().get(MEMBER).assignedPartitions());
    }

    @Test
    void recreatedPartitionIsNotAssignedWhileItsCleanupIsPending() {
        Uuid topicId = new Uuid(0L, 2L);
        GroupMetadataManagerTestContext context = context(topicId);
        // The image shows partition 2 as created again. The record that drops it from the initialization state
        // has been scheduled and is not written yet.
        update(context, PartitionChanges.on(removed(topicId).image()).recreate(topicId, 2, 5, 20L));

        var firstResponse = context.shareGroupHeartbeat(heartbeat(10)).response().getKey();
        assertEquals(Map.of(topicId, Set.of(0, 1)), group(context).targetAssignment().get(MEMBER).partitions());
        int groupEpoch = group(context).groupEpoch();

        context.time.sleep(1001L);
        context.shareGroupHeartbeat(heartbeat(firstResponse.memberEpoch()));
        assertEquals(groupEpoch, group(context).groupEpoch());
    }

    @Test
    void initializationThatWasRunningWhenTheIdWasCreatedAgainIsRepeated() {
        Uuid topicId = new Uuid(0L, 2L);
        GroupMetadataManagerTestContext context = context(topicId);
        update(context, PartitionChanges.on(removed(topicId).image()).recreate(topicId, 2, 5, 20L));
        context.groupMetadataManager.cleanupDeletedShareGroupPartitions().forEach(context::replay);
        context.shareGroupHeartbeat(heartbeat(10));
        // While the persister initializes partition 2, the ID is removed and created once more.
        update(context, PartitionChanges.on(original(topicId))
            .remove(topicId, 3, 30L)
            .remove(topicId, 2, 25L)
            .recreate(topicId, 2, 9, 25L));

        // The initialization that completes now was requested for the partition that started at leader epoch 5.
        context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(topicId, Set.of(2)))
            .records().forEach(context::replay);
        assertEquals(5, context.groupMetadataManager.shareGroupStatePartitionMetadata().get(GROUP)
            .initializedTopics().get(topicId).startLeaderEpoch(2));

        // The cleanup sees that the partition now starts at a higher leader epoch and drops it again, and the
        // next heartbeat requests the initialization again.
        context.groupMetadataManager.cleanupDeletedShareGroupPartitions().forEach(context::replay);
        assertEquals(Map.of(topicId, Set.of(0, 1)), context.groupMetadataManager.initializedShareGroupPartitions(GROUP));
        context.time.sleep(1001L);
        var result = context.shareGroupHeartbeat(heartbeat(group(context).members().get(MEMBER).memberEpoch()));
        assertTrue(result.response().getValue().isPresent());
        ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo initializing = stateRecord(result.records()).initializingTopics().get(0);
        assertEquals(List.of(2), initializing.partitions());
        assertEquals(List.of(9), initializing.partitionStartLeaderEpochs());
    }

    private static GroupMetadataManagerTestContext context(Uuid topicId) {
        CoordinatorMetadataImage image = new MetadataImageBuilder().addTopic(topicId, TOPIC, 4)
            .buildCoordinatorMetadataImage();
        ShareGroupMember member = new ShareGroupMember.Builder(MEMBER)
            .setState(MemberState.STABLE)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(9)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(TOPIC))
            .setAssignedPartitions(Map.of(topicId, Set.of(0, 1, 2, 3)))
            .build();
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(image)
            .withShareGroupAssignor(new SimpleAssignor())
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)
                .withMember(member)
                .withAssignment(MEMBER, Map.of(topicId, Set.of(0, 1, 2, 3)))
                .withAssignmentEpoch(10)
                .withMetadataHash(computeGroupHash(Map.of(TOPIC, computeTopicHash(TOPIC, image)))))
            .build();
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(), Map.of(topicId, new InitMapValue(TOPIC, Set.of(0, 1, 2, 3), 0L)), Map.of()));
        return context;
    }

    private static ShareGroup group(GroupMetadataManagerTestContext context) {
        return context.groupMetadataManager.shareGroup(GROUP);
    }

    private static MetadataImage original(Uuid topicId) {
        return new MetadataImageBuilder().addTopic(topicId, TOPIC, 4).build();
    }

    private static PartitionChanges removed(Uuid topicId) {
        return PartitionChanges.on(original(topicId)).remove(topicId, 3, 30L).remove(topicId, 2, 20L);
    }

    private static void update(GroupMetadataManagerTestContext context, PartitionChanges changes) {
        context.groupMetadataManager.onMetadataUpdate(changes.coordinatorDelta(), changes.coordinatorImage());
    }

    private static ShareGroupStatePartitionMetadataValue stateRecord(List<CoordinatorRecord> records) {
        List<CoordinatorRecord> stateRecords = records.stream()
            .filter(record -> record.key() instanceof ShareGroupStatePartitionMetadataKey).toList();
        assertEquals(1, stateRecords.size());
        return (ShareGroupStatePartitionMetadataValue) stateRecords.get(0).value().message();
    }

    private static ShareGroupHeartbeatRequestData heartbeat(int epoch) {
        return new ShareGroupHeartbeatRequestData().setGroupId(GROUP).setMemberId(MEMBER).setMemberEpoch(epoch);
    }
}
