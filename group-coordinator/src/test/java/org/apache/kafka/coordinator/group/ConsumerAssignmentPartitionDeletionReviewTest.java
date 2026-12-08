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
import org.apache.kafka.common.message.ConsumerGroupHeartbeatRequestData;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.group.assignor.UniformAssignor;
import org.apache.kafka.coordinator.group.modern.MemberState;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroup;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroupBuilder;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroupMember;
import org.apache.kafka.image.MetadataImage;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ADDRESS;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ID;
import static org.apache.kafka.coordinator.group.Utils.computeGroupHash;
import static org.apache.kafka.coordinator.group.Utils.computeTopicHash;
import static org.apache.kafka.coordinator.group.Utils.toAssignmentWithEpochs;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Consumer groups with the default (uniform) assignor around the removal of the partitions 2 and 3 of a topic
 * with four partitions.
 */
class ConsumerAssignmentPartitionDeletionReviewTest {
    private static final String GROUP = "consumer-deletion-review-group";
    private static final String MEMBER = "consumer-deletion-review-member";
    private static final String OTHER_MEMBER = "other-member";
    private static final String TOPIC = "consumer-deletion-review-topic";
    private static final String OTHER_TOPIC = "other-consumer-deletion-review-topic";
    private static final Uuid TOPIC_ID = new Uuid(31L, 37L);
    private static final Uuid OTHER_TOPIC_ID = new Uuid(41L, 43L);

    @Test
    void homogeneousDefaultConsumerAssignorMustRebalanceAfterTailRemoval() {
        assertRebalanceAfterRemoval(false);
    }

    @Test
    void heterogeneousDefaultConsumerAssignorMustRebalanceAfterTailRemoval() {
        assertRebalanceAfterRemoval(true);
    }

    private static void assertRebalanceAfterRemoval(boolean heterogeneous) {
        GroupMetadataManagerTestContext context = singleOwnerContext(heterogeneous);
        update(context, removed());

        assertDoesNotThrow(() -> context.consumerGroupHeartbeat(heartbeat(MEMBER, 10, List.of(0, 1, 2, 3))));

        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1)), group(context).targetAssignment().get(MEMBER).partitions());
        ConsumerGroupMember revoking = group(context).members().get(MEMBER);
        assertEquals(10, revoking.memberEpoch());
        assertEquals(MemberState.UNREVOKED_PARTITIONS, revoking.state());
        assertEquals(Map.of(TOPIC_ID, Map.of(0, 10, 1, 10)), revoking.assignedPartitions());
        assertEquals(Map.of(TOPIC_ID, Map.of(2, 10, 3, 10)), revoking.partitionsPendingRevocation());

        context.consumerGroupHeartbeat(heartbeat(MEMBER, 10, List.of(0, 1)));
        ConsumerGroupMember reconciled = group(context).members().get(MEMBER);
        assertEquals(11, reconciled.memberEpoch());
        assertEquals(MemberState.STABLE, reconciled.state());
        assertTrue(reconciled.partitionsPendingRevocation().isEmpty());
        if (heterogeneous) {
            assertEquals(Map.of(OTHER_TOPIC_ID, Set.of(0)), group(context).targetAssignment().get(OTHER_MEMBER).partitions());
        }
    }

    @Test
    void ownershipReportedAgainDuringRevocationDoesNotMakeRemovedIdsAssignable() {
        GroupMetadataManagerTestContext context = singleOwnerContext(false);
        update(context, removed());
        context.consumerGroupHeartbeat(heartbeat(MEMBER, 10, List.of(0, 1, 2, 3)));

        // The response was lost: the member reports the ownership that it had before the removal once more.
        assertDoesNotThrow(() -> context.consumerGroupHeartbeat(heartbeat(MEMBER, 10, List.of(0, 1, 2, 3))));

        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1)), group(context).targetAssignment().get(MEMBER).partitions());
        ConsumerGroupMember revoking = group(context).members().get(MEMBER);
        assertEquals(10, revoking.memberEpoch());
        assertEquals(MemberState.UNREVOKED_PARTITIONS, revoking.state());
        assertEquals(Map.of(TOPIC_ID, Map.of(0, 10, 1, 10)), revoking.assignedPartitions());
        assertEquals(Map.of(TOPIC_ID, Map.of(2, 10, 3, 10)), revoking.partitionsPendingRevocation());

        context.consumerGroupHeartbeat(heartbeat(MEMBER, 10, List.of(0, 1)));
        ConsumerGroupMember reconciled = group(context).members().get(MEMBER);
        assertEquals(MemberState.STABLE, reconciled.state());
        assertEquals(11, reconciled.memberEpoch());
        assertEquals(Set.of(0, 1), reconciled.assignedPartitions().get(TOPIC_ID).keySet());
        assertTrue(reconciled.partitionsPendingRevocation().isEmpty());
    }

    @Test
    void settledShrinkDoesNotRebalanceAgain() {
        GroupMetadataManagerTestContext context = singleOwnerContext(false);
        update(context, removed());
        context.consumerGroupHeartbeat(heartbeat(MEMBER, 10, List.of(0, 1, 2, 3)));
        context.consumerGroupHeartbeat(heartbeat(MEMBER, 10, List.of(0, 1)));
        int settledGroupEpoch = group(context).groupEpoch();
        int settledAssignmentEpoch = group(context).assignmentEpoch();

        for (int i = 0; i < 3; i++) {
            context.time.sleep(1001L);
            context.consumerGroupHeartbeat(heartbeat(MEMBER, 11, List.of(0, 1)));
        }

        assertEquals(settledGroupEpoch, group(context).groupEpoch());
        assertEquals(settledAssignmentEpoch, group(context).assignmentEpoch());
        assertEquals(11, group(context).members().get(MEMBER).memberEpoch());
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1)), group(context).targetAssignment().get(MEMBER).partitions());
    }

    @Test
    void memberThatOwnedOnlyRemovedPartitionsReceivesARetainedOne() {
        MetadataImage original = original();
        CoordinatorMetadataImage image = new KRaftCoordinatorMetadataImage(original);
        GroupMetadataManagerTestContext context = context(image, new ConsumerGroupBuilder(GROUP, 10)
            .withMember(member(MEMBER, TOPIC, TOPIC_ID, Set.of(0, 1)))
            .withMember(member(OTHER_MEMBER, TOPIC, TOPIC_ID, Set.of(2, 3)))
            .withAssignment(MEMBER, Map.of(TOPIC_ID, Set.of(0, 1)))
            .withAssignment(OTHER_MEMBER, Map.of(TOPIC_ID, Set.of(2, 3)))
            .withAssignmentEpoch(10)
            .withMetadataHash(computeGroupHash(Map.of(TOPIC, computeTopicHash(TOPIC, image)))));
        update(context, removed());

        // The first heartbeat after the removal computes the new target: one retained partition for each member.
        context.consumerGroupHeartbeat(heartbeat(MEMBER, 10, List.of(0, 1)));
        Set<Integer> targetOfMember = group(context).targetAssignment().get(MEMBER).partitions().get(TOPIC_ID);
        Set<Integer> targetOfOther = group(context).targetAssignment().get(OTHER_MEMBER).partitions().get(TOPIC_ID);
        assertEquals(1, targetOfMember.size());
        assertEquals(1, targetOfOther.size());
        Set<Integer> covered = new HashSet<>(targetOfMember);
        covered.addAll(targetOfOther);
        assertEquals(Set.of(0, 1), covered);

        // The owner of the removed partitions revokes them and waits for the partition that the other member
        // still has to give up.
        context.consumerGroupHeartbeat(heartbeat(OTHER_MEMBER, 10, List.of(2, 3)));
        assertEquals(MemberState.UNREVOKED_PARTITIONS, group(context).members().get(OTHER_MEMBER).state());
        assertEquals(Map.of(TOPIC_ID, Map.of(2, 10, 3, 10)), group(context).members().get(OTHER_MEMBER).partitionsPendingRevocation());
        context.consumerGroupHeartbeat(heartbeat(OTHER_MEMBER, 10, List.of()));
        assertEquals(MemberState.UNRELEASED_PARTITIONS, group(context).members().get(OTHER_MEMBER).state());
        assertTrue(group(context).members().get(OTHER_MEMBER).assignedPartitions().isEmpty());

        // The other member acknowledges its revocation, which releases the partition.
        context.consumerGroupHeartbeat(heartbeat(MEMBER, 10, List.copyOf(targetOfMember)));
        assertEquals(MemberState.STABLE, group(context).members().get(MEMBER).state());
        context.consumerGroupHeartbeat(heartbeat(OTHER_MEMBER, 11, List.of()));

        ConsumerGroupMember other = group(context).members().get(OTHER_MEMBER);
        assertEquals(MemberState.STABLE, other.state());
        assertEquals(targetOfOther, other.assignedPartitions().get(TOPIC_ID).keySet());
        assertEquals(targetOfMember, group(context).members().get(MEMBER).assignedPartitions().get(TOPIC_ID).keySet());
        assertTrue(other.partitionsPendingRevocation().isEmpty());
    }

    @Test
    void recreatedPartitionsAreAssignedAgain() {
        GroupMetadataManagerTestContext context = singleOwnerContext(false);
        PartitionChanges removed = removed();
        update(context, removed);
        context.consumerGroupHeartbeat(heartbeat(MEMBER, 10, List.of(0, 1, 2, 3)));
        context.consumerGroupHeartbeat(heartbeat(MEMBER, 10, List.of(0, 1)));
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1)), group(context).targetAssignment().get(MEMBER).partitions());

        // The topic grows to four partitions again: the IDs 2 and 3 continue after the removed data.
        update(context, PartitionChanges.on(removed.image())
            .recreate(TOPIC_ID, 2, 3, 20L)
            .recreate(TOPIC_ID, 3, 5, 30L));
        context.consumerGroupHeartbeat(heartbeat(MEMBER, 11, List.of(0, 1)));

        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1, 2, 3)), group(context).targetAssignment().get(MEMBER).partitions());
        ConsumerGroupMember member = group(context).members().get(MEMBER);
        assertEquals(MemberState.STABLE, member.state());
        assertEquals(Set.of(0, 1, 2, 3), member.assignedPartitions().get(TOPIC_ID).keySet());
    }

    @Test
    void drainingPartitionsStayAssignedWithoutARebalance() {
        GroupMetadataManagerTestContext context = singleOwnerContext(false);
        int groupEpoch = group(context).groupEpoch();

        // Draining partitions still exist: consumers read them to their end.
        update(context, PartitionChanges.on(original()).drain(TOPIC_ID, 3).drain(TOPIC_ID, 2));
        context.consumerGroupHeartbeat(heartbeat(MEMBER, 10, List.of(0, 1, 2, 3)));

        assertEquals(groupEpoch, group(context).groupEpoch());
        assertEquals(Map.of(TOPIC_ID, Set.of(0, 1, 2, 3)), group(context).targetAssignment().get(MEMBER).partitions());
        ConsumerGroupMember member = group(context).members().get(MEMBER);
        assertEquals(MemberState.STABLE, member.state());
        assertEquals(10, member.memberEpoch());
        assertEquals(Set.of(0, 1, 2, 3), member.assignedPartitions().get(TOPIC_ID).keySet());
    }

    /** The member owns all four partitions. With a heterogeneous subscription, another member owns another topic. */
    private static GroupMetadataManagerTestContext singleOwnerContext(boolean heterogeneous) {
        CoordinatorMetadataImage image = new KRaftCoordinatorMetadataImage(original());
        ConsumerGroupBuilder group = new ConsumerGroupBuilder(GROUP, 10)
            .withMember(member(MEMBER, TOPIC, TOPIC_ID, Set.of(0, 1, 2, 3)))
            .withAssignment(MEMBER, Map.of(TOPIC_ID, Set.of(0, 1, 2, 3)))
            .withAssignmentEpoch(10);
        if (heterogeneous) {
            group.withMember(member(OTHER_MEMBER, OTHER_TOPIC, OTHER_TOPIC_ID, Set.of(0)))
                .withAssignment(OTHER_MEMBER, Map.of(OTHER_TOPIC_ID, Set.of(0)))
                .withMetadataHash(computeGroupHash(Map.of(TOPIC, computeTopicHash(TOPIC, image),
                    OTHER_TOPIC, computeTopicHash(OTHER_TOPIC, image))));
        } else {
            group.withMetadataHash(computeGroupHash(Map.of(TOPIC, computeTopicHash(TOPIC, image))));
        }
        return context(image, group);
    }

    private static GroupMetadataManagerTestContext context(CoordinatorMetadataImage image, ConsumerGroupBuilder group) {
        return new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(image)
            .withConfig(GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNORS_CONFIG, List.of(new UniformAssignor()))
            .withConfig(GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withConsumerGroup(group)
            .build();
    }

    private static ConsumerGroup group(GroupMetadataManagerTestContext context) {
        return context.groupMetadataManager.consumerGroup(GROUP);
    }

    private static MetadataImage original() {
        return new MetadataImageBuilder().addTopic(TOPIC_ID, TOPIC, 4).addTopic(OTHER_TOPIC_ID, OTHER_TOPIC, 1).build();
    }

    private static PartitionChanges removed() {
        return PartitionChanges.on(original()).remove(TOPIC_ID, 3, 30L).remove(TOPIC_ID, 2, 20L);
    }

    private static void update(GroupMetadataManagerTestContext context, PartitionChanges changes) {
        context.groupMetadataManager.onMetadataUpdate(changes.coordinatorDelta(), changes.coordinatorImage());
    }

    private static ConsumerGroupHeartbeatRequestData heartbeat(String memberId, int memberEpoch, List<Integer> ownedPartitions) {
        return new ConsumerGroupHeartbeatRequestData()
            .setGroupId(GROUP).setMemberId(memberId).setMemberEpoch(memberEpoch)
            .setTopicPartitions(ownedPartitions.isEmpty() ? List.of() : List.of(
                new ConsumerGroupHeartbeatRequestData.TopicPartitions().setTopicId(TOPIC_ID).setPartitions(ownedPartitions)));
    }

    private static ConsumerGroupMember member(String id, String topic, Uuid topicId, Set<Integer> partitions) {
        return new ConsumerGroupMember.Builder(id).setState(MemberState.STABLE)
            .setMemberEpoch(10).setPreviousMemberEpoch(9)
            .setClientId(DEFAULT_CLIENT_ID).setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setRebalanceTimeoutMs(5000).setSubscribedTopicNames(List.of(topic))
            .setServerAssignorName(UniformAssignor.NAME)
            .setAssignedPartitions(toAssignmentWithEpochs(Map.of(topicId, partitions), 10))
            .build();
    }
}
