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
import org.apache.kafka.common.message.ShareGroupHeartbeatResponseData;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorResult;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.group.api.assignor.GroupAssignment;
import org.apache.kafka.coordinator.group.api.assignor.GroupSpec;
import org.apache.kafka.coordinator.group.api.assignor.MemberAssignment;
import org.apache.kafka.coordinator.group.api.assignor.ShareGroupPartitionAssignor;
import org.apache.kafka.coordinator.group.api.assignor.SubscribedTopicDescriber;
import org.apache.kafka.coordinator.group.api.assignor.SubscriptionType;
import org.apache.kafka.coordinator.group.assignor.SimpleAssignor;
import org.apache.kafka.coordinator.group.generated.ShareGroupStatePartitionMetadataKey;
import org.apache.kafka.coordinator.group.generated.ShareGroupStatePartitionMetadataValue;
import org.apache.kafka.coordinator.group.modern.Assignment;
import org.apache.kafka.coordinator.group.modern.MemberAssignmentImpl;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup.ShareGroupStatePartitionMetadataInfo;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.server.share.persister.InitializeShareGroupStateParameters;
import org.apache.kafka.server.share.persister.PartitionStateData;
import org.apache.kafka.server.share.persister.TopicData;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.kafka.coordinator.group.api.assignor.SubscriptionType.HOMOGENEOUS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The target assignment of a share group between a metadata update that removes partitions, or creates a removed
 * partition ID again, and the record that drops those partitions from the initialization state of the group.
 * That record is written by a cleanup of its own, which may not have run yet or whose write may have failed.
 * The assignor is given only the partitions whose initialization state refers to existing data, so the group
 * does not depend on the record: it settles with one new assignment and without changing what is persisted.
 * <p>
 * The group is subscribed to the topic {@code first} with four partitions and the topic {@code second} with
 * three. The members joined through heartbeats and the state of every partition was initialized. With a
 * homogeneous subscription the three members subscribe to both topics; with a heterogeneous one, one member
 * subscribes to both, one to {@code first} only and one to {@code second} only. The partitions 3 and 2 of
 * {@code first} are then removed, and in some tests partition 2 is created again.
 */
class ShareAssignmentPendingCleanupTest {
    private static final String GROUP = "share-group";
    private static final String FIRST = "first";
    private static final String SECOND = "second";
    private static final Uuid FIRST_ID = new Uuid(151L, 157L);
    private static final Uuid SECOND_ID = new Uuid(163L, 167L);
    private static final String MEMBER_BOTH = "member-both";
    private static final String MEMBER_FIRST = "member-first";
    private static final String MEMBER_SECOND = "member-second";
    private static final int START_LEADER_EPOCH = 5;

    @ParameterizedTest
    @EnumSource(SubscriptionType.class)
    void removedPartitionsAreNotAssignedWhileTheirCleanupIsPending(SubscriptionType subscriptionType) {
        Fixture fixture = new Fixture(subscriptionType);
        assertEquals(Set.of(0, 1, 2, 3), fixture.covered(FIRST_ID));
        assertEquals(Set.of(0, 1, 2), fixture.covered(SECOND_ID));

        // The image no longer has the partitions. The record that drops them has not been written.
        fixture.update(removed());
        fixture.heartbeatAll();

        assertEquals(Set.of(0, 1), fixture.covered(FIRST_ID));
        assertEquals(Set.of(0, 1, 2), fixture.covered(SECOND_ID));
        fixture.assertMembersFollowTheirTargets();
        fixture.assertSettled();
        // Nothing but the cleanup changes the initialization state.
        assertEquals(Set.of(0, 1, 2, 3), fixture.state().initializedTopics().get(FIRST_ID).partitions());
    }

    @ParameterizedTest
    @EnumSource(SubscriptionType.class)
    void recreatedPartitionIsNotAssignedWhileItsCleanupIsPending(SubscriptionType subscriptionType) {
        Fixture fixture = new Fixture(subscriptionType);

        // Partition 2 exists again. Its initialization state is that of the removed data.
        fixture.update(recreated());
        fixture.heartbeatAll();

        assertEquals(Set.of(0, 1), fixture.covered(FIRST_ID));
        assertEquals(Set.of(0, 1, 2), fixture.covered(SECOND_ID));
        fixture.assertMembersFollowTheirTargets();
        fixture.assertSettled();
        assertEquals(Set.of(0, 1, 2, 3), fixture.state().initializedTopics().get(FIRST_ID).partitions());
        assertEquals(0, fixture.state().initializedTopics().get(FIRST_ID).startLeaderEpoch(2));
    }

    @ParameterizedTest
    @EnumSource(SubscriptionType.class)
    void groupSettlesWithOneNewAssignmentAfterTheMetadataUpdate(SubscriptionType subscriptionType) {
        Fixture fixture = new Fixture(subscriptionType);
        int groupEpoch = fixture.group().groupEpoch();

        fixture.update(recreated());
        fixture.heartbeatAll();

        // The changed partition count of the topic bumps the group epoch once. No heartbeat bumps it again.
        assertEquals(groupEpoch + 1, fixture.group().groupEpoch());
        assertEquals(groupEpoch + 1, fixture.group().assignmentEpoch());
        fixture.assertSettled();
        assertEquals(groupEpoch + 1, fixture.group().groupEpoch());
    }

    @ParameterizedTest
    @EnumSource(SubscriptionType.class)
    void failedCleanupWriteLeavesTheAssignmentStable(SubscriptionType subscriptionType) {
        Fixture fixture = new Fixture(subscriptionType);
        fixture.update(recreated());

        // The cleanup generates its record, the write fails and the runtime reverts the replayed state.
        fixture.failCleanupWrite();
        assertEquals(Set.of(0, 1, 2, 3), fixture.state().initializedTopics().get(FIRST_ID).partitions());

        fixture.heartbeatAll();
        assertEquals(Set.of(0, 1), fixture.covered(FIRST_ID));
        assertEquals(Set.of(0, 1, 2), fixture.covered(SECOND_ID));
        fixture.assertSettled();

        // A second failure changes nothing either.
        fixture.failCleanupWrite();
        fixture.assertSettled();
        assertEquals(Set.of(0, 1), fixture.covered(FIRST_ID));
    }

    @ParameterizedTest
    @EnumSource(SubscriptionType.class)
    void replayOfTheCleanupRecordLeavesTheAssignmentOfTheRemainingPartitionsUnchanged(SubscriptionType subscriptionType) {
        Fixture fixture = new Fixture(subscriptionType);
        fixture.update(removed());
        fixture.heartbeatAll();
        Map<String, Map<Uuid, Set<Integer>>> targets = fixture.targets();
        int groupEpoch = fixture.group().groupEpoch();

        fixture.cleanup();
        assertEquals(Set.of(0, 1), fixture.state().initializedTopics().get(FIRST_ID).partitions());
        List<HeartbeatResult> heartbeats = fixture.heartbeatAll();

        // The assignment was already that of the reduced state: no partition has to be initialized, nothing
        // is rebalanced.
        heartbeats.forEach(heartbeat -> assertEquals(Optional.empty(), heartbeat.response().getValue()));
        assertEquals(targets, fixture.targets());
        assertEquals(groupEpoch, fixture.group().groupEpoch());
        fixture.assertMembersFollowTheirTargets();
        fixture.assertSettled();
    }

    @ParameterizedTest
    @EnumSource(SubscriptionType.class)
    void recreatedPartitionIsAssignedOnlyOnceItIsInitializedAgain(SubscriptionType subscriptionType) {
        Fixture fixture = new Fixture(subscriptionType);
        fixture.update(recreated());
        fixture.failCleanupWrite();
        fixture.heartbeatAll();
        Map<String, Map<Uuid, Set<Integer>>> targets = fixture.targets();
        int groupEpoch = fixture.group().groupEpoch();

        // The retried cleanup is written. The next heartbeat asks the persister to initialize partition 2
        // again; until that completes, the assignment stays what it was.
        fixture.cleanup();
        List<HeartbeatResult> heartbeats = fixture.heartbeatAll();

        List<InitializeShareGroupStateParameters> initializations = heartbeats.stream()
            .flatMap(heartbeat -> heartbeat.response().getValue().stream()).toList();
        assertEquals(1, initializations.size());
        assertEquals(1, initializations.get(0).groupTopicPartitionData().topicsData().size());
        TopicData<PartitionStateData> initialization = initializations.get(0).groupTopicPartitionData().topicsData().get(0);
        assertEquals(FIRST_ID, initialization.topicId());
        assertEquals(List.of(2), initialization.partitions().stream().map(PartitionStateData::partition).toList());
        ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo initializing = stateRecords(heartbeats).get(0).initializingTopics().get(0);
        assertEquals(List.of(2), initializing.partitions());
        assertEquals(List.of(START_LEADER_EPOCH), initializing.partitionStartLeaderEpochs());
        assertEquals(targets, fixture.targets());
        assertEquals(groupEpoch, fixture.group().groupEpoch());
        // Further heartbeats do not request the initialization again while it is running.
        fixture.heartbeatAll().forEach(heartbeat -> assertEquals(Optional.empty(), heartbeat.response().getValue()));
        assertEquals(targets, fixture.targets());

        // The persister completes the initialization. Only now the partition is assignable.
        fixture.context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(FIRST_ID, Set.of(2)))
            .records().forEach(fixture.context::replay);
        fixture.heartbeatAll();

        assertEquals(Set.of(0, 1, 2), fixture.covered(FIRST_ID));
        assertEquals(Set.of(0, 1, 2), fixture.covered(SECOND_ID));
        assertEquals(groupEpoch + 1, fixture.group().groupEpoch());
        fixture.assertMembersFollowTheirTargets();
        fixture.assertSettled();
        assertEquals(START_LEADER_EPOCH, fixture.state().initializedTopics().get(FIRST_ID).startLeaderEpoch(2));
    }

    @ParameterizedTest
    @EnumSource(SubscriptionType.class)
    void topicThatDidNotChangeStaysAssignedAndInitialized(SubscriptionType subscriptionType) {
        Fixture fixture = new Fixture(subscriptionType);
        Map<Uuid, Set<Integer>> secondOnlyMemberBefore = fixture.target(MEMBER_SECOND);

        fixture.update(recreated());
        fixture.heartbeatAll();

        assertEquals(Set.of(0, 1, 2), fixture.covered(SECOND_ID));
        assertEquals(Set.of(0, 1, 2), fixture.state().initializedTopics().get(SECOND_ID).partitions());
        fixture.targets().forEach((member, target) -> target.forEach((topicId, partitions) -> {
            if (topicId.equals(FIRST_ID)) {
                assertTrue(Set.of(0, 1).containsAll(partitions), "Partitions of " + FIRST + " assigned to " + member + ": " + partitions);
            } else {
                assertTrue(Set.of(0, 1, 2).containsAll(partitions), "Partitions of " + SECOND + " assigned to " + member + ": " + partitions);
            }
        }));
        if (subscriptionType != HOMOGENEOUS) {
            // The member that is subscribed to the unchanged topic alone keeps what it had.
            assertEquals(secondOnlyMemberBefore, fixture.target(MEMBER_SECOND));
            assertEquals(Set.of(SECOND_ID), fixture.target(MEMBER_SECOND).keySet());
            assertEquals(Set.of(FIRST_ID), fixture.target(MEMBER_FIRST).keySet());
        }

        fixture.cleanup();
        fixture.heartbeatAll();
        assertEquals(Set.of(0, 1, 2), fixture.covered(SECOND_ID));
        assertEquals(Set.of(0, 1, 2), fixture.state().initializedTopics().get(SECOND_ID).partitions());
    }

    @ParameterizedTest
    @EnumSource(SubscriptionType.class)
    void assignorIsOfferedOnlyPartitionsWhoseInitializationStateRefersToExistingData(SubscriptionType subscriptionType) {
        // This assignor assigns whatever the group reports as assignable, without looking at partition counts.
        OfferRecordingAssignor assignor = new OfferRecordingAssignor();
        Fixture fixture = new Fixture(subscriptionType, assignor, false);
        assertEquals(Map.of(FIRST_ID, Set.of(0, 1, 2, 3), SECOND_ID, Set.of(0, 1, 2)), assignor.lastOffer());

        fixture.update(removed());
        fixture.heartbeatAll();
        assertEquals(Map.of(FIRST_ID, Set.of(0, 1), SECOND_ID, Set.of(0, 1, 2)), assignor.lastOffer());
        assertEquals(Set.of(0, 1), fixture.covered(FIRST_ID));
        fixture.assertSettled();

        // The ID 2 is created again before the cleanup of its removal has been written.
        fixture.update(recreated());
        fixture.heartbeatAll();
        assertEquals(Map.of(FIRST_ID, Set.of(0, 1), SECOND_ID, Set.of(0, 1, 2)), assignor.lastOffer());
        fixture.assertSettled();

        fixture.cleanup();
        fixture.heartbeatAll();
        fixture.context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(FIRST_ID, Set.of(2)))
            .records().forEach(fixture.context::replay);
        fixture.heartbeatAll();
        assertEquals(Map.of(FIRST_ID, Set.of(0, 1, 2), SECOND_ID, Set.of(0, 1, 2)), assignor.lastOffer());
        assertEquals(Set.of(0, 1, 2), fixture.covered(FIRST_ID));
        fixture.assertSettled();
    }

    @ParameterizedTest
    @EnumSource(SubscriptionType.class)
    void offloadedAssignorIsOfferedTheSamePartitions(SubscriptionType subscriptionType) {
        OfferRecordingAssignor assignor = new OfferRecordingAssignor();
        Fixture fixture = new Fixture(subscriptionType, assignor, true);
        assertEquals(Map.of(FIRST_ID, Set.of(0, 1, 2, 3), SECOND_ID, Set.of(0, 1, 2)), assignor.lastOffer());

        fixture.update(recreated());
        // The assignment is computed outside the heartbeat and installed afterwards.
        fixture.heartbeatAll();
        fixture.heartbeatAll();

        assertEquals(Map.of(FIRST_ID, Set.of(0, 1), SECOND_ID, Set.of(0, 1, 2)), assignor.lastOffer());
        assertEquals(Set.of(0, 1), fixture.covered(FIRST_ID));
        assertEquals(Set.of(0, 1, 2), fixture.covered(SECOND_ID));
        fixture.assertSettled();
    }

    @Test
    void partitionThatIsInitializedSinceItsRecreationStaysAssignable() {
        OfferRecordingAssignor assignor = new OfferRecordingAssignor();
        Fixture fixture = new Fixture(HOMOGENEOUS, assignor, false);
        fixture.update(recreated());
        fixture.cleanup();
        fixture.heartbeatAll();
        fixture.context.groupMetadataManager.initializeShareGroupState(GROUP, Map.of(FIRST_ID, Set.of(2)))
            .records().forEach(fixture.context::replay);
        fixture.heartbeatAll();
        assertEquals(Set.of(0, 1, 2), assignor.lastOffer().get(FIRST_ID));

        // An unrelated metadata change of another topic computes a new assignment from the same state.
        fixture.update(PartitionChanges.on(recreated().image()).create(SECOND_ID, 3));
        fixture.heartbeatAll();

        assertEquals(Set.of(0, 1, 2), assignor.lastOffer().get(FIRST_ID));
        assertEquals(Set.of(0, 1, 2), fixture.covered(FIRST_ID));
    }

    private static MetadataImage original() {
        return new MetadataImageBuilder().addTopic(FIRST_ID, FIRST, 4).addTopic(SECOND_ID, SECOND, 3).build();
    }

    private static PartitionChanges removed() {
        return PartitionChanges.on(original()).remove(FIRST_ID, 3, 30L).remove(FIRST_ID, 2, 20L);
    }

    private static PartitionChanges recreated() {
        return PartitionChanges.on(original())
            .remove(FIRST_ID, 3, 30L)
            .remove(FIRST_ID, 2, 20L)
            .recreate(FIRST_ID, 2, START_LEADER_EPOCH, 20L);
    }

    private static List<ShareGroupStatePartitionMetadataValue> stateRecords(List<HeartbeatResult> heartbeats) {
        List<ShareGroupStatePartitionMetadataValue> values = new ArrayList<>();
        heartbeats.forEach(heartbeat -> heartbeat.records().forEach(record -> {
            if (record.key() instanceof ShareGroupStatePartitionMetadataKey) {
                values.add((ShareGroupStatePartitionMetadataValue) record.value().message());
            }
        }));
        return values;
    }

    /** The result of a share-group heartbeat: the response with the initialization that it requests, if any. */
    private record HeartbeatResult(
        Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>> response,
        List<CoordinatorRecord> records
    ) { }

    /**
     * Assigns to every member every partition of its subscribed topics that the group reports as assignable, and
     * records what was assignable. It does not consult the partition counts of the topics.
     */
    private static final class OfferRecordingAssignor implements ShareGroupPartitionAssignor {
        private final List<Map<Uuid, Set<Integer>>> offers = new ArrayList<>();

        @Override
        public String name() {
            return "offer-recording";
        }

        @Override
        public synchronized GroupAssignment assign(GroupSpec groupSpec, SubscribedTopicDescriber subscribedTopicDescriber) {
            Map<Uuid, Set<Integer>> offer = new HashMap<>();
            for (Uuid topicId : List.of(FIRST_ID, SECOND_ID)) {
                for (int partition = 0; partition < 8; partition++) {
                    if (groupSpec.isPartitionAssignable(topicId, partition)) {
                        offer.computeIfAbsent(topicId, __ -> new HashSet<>()).add(partition);
                    }
                }
            }
            offers.add(offer);
            Map<String, MemberAssignment> members = new HashMap<>();
            for (String memberId : groupSpec.memberIds()) {
                Map<Uuid, Set<Integer>> partitions = new HashMap<>();
                for (Uuid topicId : groupSpec.memberSubscription(memberId).subscribedTopicIds()) {
                    if (offer.containsKey(topicId)) {
                        partitions.put(topicId, new HashSet<>(offer.get(topicId)));
                    }
                }
                members.put(memberId, new MemberAssignmentImpl(partitions));
            }
            return new GroupAssignment(members);
        }

        private synchronized Map<Uuid, Set<Integer>> lastOffer() {
            return offers.get(offers.size() - 1);
        }
    }

    /**
     * A share group whose members joined through heartbeats and whose partitions are all initialized.
     */
    private static final class Fixture {
        private final GroupMetadataManagerTestContext context;
        private final Map<String, List<String>> subscriptions = new LinkedHashMap<>();

        private Fixture(SubscriptionType subscriptionType) {
            this(subscriptionType, new SimpleAssignor(), false);
        }

        private Fixture(SubscriptionType subscriptionType, ShareGroupPartitionAssignor assignor, boolean offloadAssignor) {
            context = new GroupMetadataManagerTestContext.Builder()
                .withMetadataImage(new KRaftCoordinatorMetadataImage(original()))
                .withShareGroupAssignor(assignor)
                .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
                .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, offloadAssignor)
                .build();
            subscriptions.put(MEMBER_BOTH, List.of(FIRST, SECOND));
            subscriptions.put(MEMBER_FIRST, subscriptionType == HOMOGENEOUS ? List.of(FIRST, SECOND) : List.of(FIRST));
            subscriptions.put(MEMBER_SECOND, subscriptionType == HOMOGENEOUS ? List.of(FIRST, SECOND) : List.of(SECOND));

            subscriptions.forEach((memberId, topics) -> {
                context.shareGroupHeartbeat(new ShareGroupHeartbeatRequestData()
                    .setGroupId(GROUP).setMemberId(memberId).setMemberEpoch(0).setSubscribedTopicNames(topics));
                context.processTasks();
            });
            // The persister initializes the state of every partition.
            context.groupMetadataManager.initializeShareGroupState(GROUP,
                Map.of(FIRST_ID, Set.of(0, 1, 2, 3), SECOND_ID, Set.of(0, 1, 2))).records().forEach(context::replay);
            for (int i = 0; i < 3; i++) {
                heartbeatAll();
            }
            assertEquals(subscriptionType, group().subscriptionType());
            assertSettled();
        }

        private ShareGroup group() {
            return context.groupMetadataManager.shareGroup(GROUP);
        }

        private ShareGroupStatePartitionMetadataInfo state() {
            return context.groupMetadataManager.shareGroupStatePartitionMetadata().get(GROUP);
        }

        private void update(PartitionChanges changes) {
            context.groupMetadataManager.onMetadataUpdate(changes.coordinatorDelta(), changes.coordinatorImage());
        }

        /** Every member heartbeats once with its current epoch. */
        private List<HeartbeatResult> heartbeatAll() {
            List<HeartbeatResult> results = new ArrayList<>();
            context.time.sleep(1001L);
            for (String memberId : subscriptions.keySet()) {
                CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result =
                    context.shareGroupHeartbeat(new ShareGroupHeartbeatRequestData()
                        .setGroupId(GROUP).setMemberId(memberId).setMemberEpoch(group().members().get(memberId).memberEpoch()));
                results.add(new HeartbeatResult(result.response(), result.records()));
                // Installs the assignment of an offloaded assignor, if one was computing.
                context.processTasks();
            }
            return results;
        }

        /** Writes the record of the cleanup of removed and recreated partitions. */
        private void cleanup() {
            List<CoordinatorRecord> records = context.groupMetadataManager.cleanupDeletedShareGroupPartitions();
            assertEquals(1, records.size());
            records.forEach(context::replay);
        }

        /** The cleanup generates its record and replays it, the write fails and the state is reverted. */
        private void failCleanupWrite() {
            context.commit();
            ShareGroupStatePartitionMetadataInfo before = state();
            List<CoordinatorRecord> records = context.groupMetadataManager.cleanupDeletedShareGroupPartitions();
            assertEquals(1, records.size());
            records.forEach(context::replay);
            context.rollback();
            assertEquals(before, state());
        }

        private Map<Uuid, Set<Integer>> target(String memberId) {
            Map<Uuid, Set<Integer>> target = new HashMap<>();
            Assignment assignment = group().targetAssignment().get(memberId);
            if (assignment != null) {
                assignment.partitions().forEach((topicId, partitions) -> target.put(topicId, Set.copyOf(partitions)));
            }
            return target;
        }

        private Map<String, Map<Uuid, Set<Integer>>> targets() {
            Map<String, Map<Uuid, Set<Integer>>> targets = new HashMap<>();
            subscriptions.keySet().forEach(memberId -> targets.put(memberId, target(memberId)));
            return targets;
        }

        /** The partitions of the topic that are assigned to at least one member. */
        private Set<Integer> covered(Uuid topicId) {
            Set<Integer> covered = new HashSet<>();
            targets().values().forEach(target -> covered.addAll(target.getOrDefault(topicId, Set.of())));
            return covered;
        }

        private void assertMembersFollowTheirTargets() {
            subscriptions.keySet().forEach(memberId ->
                assertEquals(target(memberId), group().members().get(memberId).assignedPartitions(), "Assignment of " + memberId));
        }

        /**
         * Further heartbeats neither bump the group epoch nor change the assignment or the initialization state,
         * and they request no initialization.
         */
        private void assertSettled() {
            int groupEpoch = group().groupEpoch();
            Map<String, Map<Uuid, Set<Integer>>> targets = targets();
            ShareGroupStatePartitionMetadataInfo state = state();
            for (int round = 0; round < 3; round++) {
                List<HeartbeatResult> heartbeats = heartbeatAll();
                heartbeats.forEach(heartbeat -> assertEquals(Optional.empty(), heartbeat.response().getValue()));
                assertEquals(List.of(), stateRecords(heartbeats));
                assertEquals(groupEpoch, group().groupEpoch(), "Group epoch after " + (round + 1) + " more heartbeats of every member");
                assertEquals(groupEpoch, group().assignmentEpoch());
                assertEquals(targets, targets());
                assertEquals(state, state());
                assertFalse(context.groupMetadataManager.initializedAssignmentPending(group()));
            }
        }
    }
}
