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
package org.apache.kafka.coordinator.group.assignor;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.group.api.assignor.GroupAssignment;
import org.apache.kafka.coordinator.group.api.assignor.GroupSpec;
import org.apache.kafka.coordinator.group.api.assignor.PartitionAssignor;
import org.apache.kafka.coordinator.group.api.assignor.SubscriptionType;
import org.apache.kafka.coordinator.group.modern.Assignment;
import org.apache.kafka.coordinator.group.modern.GroupSpecImpl;
import org.apache.kafka.coordinator.group.modern.MemberSubscriptionAndAssignmentImpl;
import org.apache.kafka.coordinator.group.modern.SubscribedTopicDescriberImpl;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup.InitMapValue;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static org.apache.kafka.coordinator.group.api.assignor.SubscriptionType.HETEROGENEOUS;
import static org.apache.kafka.coordinator.group.api.assignor.SubscriptionType.HOMOGENEOUS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AssignmentPartitionShrinkTest {
    private static final Uuid FIRST_TOPIC = new Uuid(53L, 59L);
    private static final Uuid SECOND_TOPIC = new Uuid(61L, 67L);

    static Stream<Arguments> assignors() {
        return Stream.of(new UniformAssignor(), new RangeAssignor(), new SimpleAssignor())
            .flatMap(assignor -> Stream.of(Arguments.of(assignor, HOMOGENEOUS), Arguments.of(assignor, HETEROGENEOUS)));
    }

    @ParameterizedTest
    @MethodSource("assignors")
    void shrinkingSeveralTopicsKeepsEveryLivePartitionAndNeverMutatesPriorOwnership(
        PartitionAssignor assignor,
        SubscriptionType subscriptionType
    ) {
        Map<String, MemberSubscriptionAndAssignmentImpl> members = new LinkedHashMap<>();
        if (subscriptionType == HOMOGENEOUS) {
            members.put("a", member(Set.of(FIRST_TOPIC, SECOND_TOPIC), Map.of(FIRST_TOPIC, Set.of(0, 1, 2, 3))));
            members.put("b", member(Set.of(FIRST_TOPIC, SECOND_TOPIC), Map.of(SECOND_TOPIC, Set.of(0, 1, 2, 3))));
        } else {
            members.put("a", member(Set.of(FIRST_TOPIC, SECOND_TOPIC),
                Map.of(FIRST_TOPIC, Set.of(0, 1, 2, 3), SECOND_TOPIC, Set.of(0, 1))));
            members.put("b", member(Set.of(SECOND_TOPIC), Map.of(SECOND_TOPIC, Set.of(2, 3))));
        }
        Map<String, Map<Uuid, Set<Integer>>> priorAssignments = new HashMap<>();
        members.forEach((id, member) -> {
            Map<Uuid, Set<Integer>> prior = new HashMap<>();
            member.partitions().forEach((topicId, partitions) -> prior.put(topicId, new HashSet<>(partitions)));
            priorAssignments.put(id, prior);
        });
        var metadata = new MetadataImageBuilder().addTopic(FIRST_TOPIC, "first", 2)
            .addTopic(SECOND_TOPIC, "second", 1).buildCoordinatorMetadataImage();

        // The share assignor only assigns initialized partitions. Its initialization state still names the
        // removed partitions, as it does until the coordinator has cleaned it up.
        GroupSpec groupSpec = assignor instanceof SimpleAssignor
            ? new GroupSpecImpl.ShareGroupSpec(metadata, members, subscriptionType, Map.of(
                FIRST_TOPIC, new InitMapValue("first", Set.of(0, 1, 2, 3), 0L),
                SECOND_TOPIC, new InitMapValue("second", Set.of(0, 1, 2, 3), 0L)))
            : new GroupSpecImpl.ConsumerGroupSpec(metadata, members, subscriptionType);
        GroupAssignment assignment = assignor.assign(groupSpec, new SubscribedTopicDescriberImpl(metadata));

        Map<Uuid, Set<Integer>> covered = new HashMap<>();
        Map<Uuid, Map<Integer, Integer>> ownerCounts = new HashMap<>();
        assignment.members().forEach((id, assigned) -> assigned.partitions().forEach((topicId, partitions) -> {
            assertTrue(members.get(id).subscribedTopicIds().contains(topicId));
            int partitionCount = topicId.equals(FIRST_TOPIC) ? 2 : 1;
            partitions.forEach(partition -> assertTrue(partition >= 0 && partition < partitionCount,
                "Removed partition " + topicId + "-" + partition + " assigned to " + id));
            covered.computeIfAbsent(topicId, __ -> new HashSet<>()).addAll(partitions);
            partitions.forEach(partition -> ownerCounts.computeIfAbsent(topicId, __ -> new HashMap<>())
                .merge(partition, 1, Integer::sum));
        }));
        assertEquals(Map.of(FIRST_TOPIC, Set.of(0, 1), SECOND_TOPIC, Set.of(0)), covered);
        if (assignor instanceof UniformAssignor || assignor instanceof RangeAssignor) {
            assertEquals(Map.of(FIRST_TOPIC, Map.of(0, 1, 1, 1), SECOND_TOPIC, Map.of(0, 1)), ownerCounts);
        }
        members.forEach((id, member) -> assertEquals(priorAssignments.get(id), member.partitions()));
        if (subscriptionType == HETEROGENEOUS) {
            assertEquals(Set.of(0, 1), assignment.members().get("a").partitions().get(FIRST_TOPIC));
        }
    }

    @ParameterizedTest
    @EnumSource(SubscriptionType.class)
    void shareAssignmentsMustRespectInitializationBoundsForPreviouslyOwnedPartitions(SubscriptionType subscriptionType) {
        Map<String, MemberSubscriptionAndAssignmentImpl> members = new LinkedHashMap<>();
        members.put("a", member(Set.of(FIRST_TOPIC, SECOND_TOPIC),
            Map.of(FIRST_TOPIC, Set.of(0, 1, 2), SECOND_TOPIC, Set.of(0, 1))));
        members.put("b", member(subscriptionType == HOMOGENEOUS ? Set.of(FIRST_TOPIC, SECOND_TOPIC) : Set.of(SECOND_TOPIC),
            Map.of(SECOND_TOPIC, Set.of(0, 1))));
        var metadata = new MetadataImageBuilder().addTopic(FIRST_TOPIC, "first", 3)
            .addTopic(SECOND_TOPIC, "second", 2).buildCoordinatorMetadataImage();
        GroupAssignment assignment = new SimpleAssignor().assign(new GroupSpecImpl.ShareGroupSpec(metadata, members,
            subscriptionType, Map.of(
                FIRST_TOPIC, new InitMapValue("first", Set.of(0), 0L),
                SECOND_TOPIC, new InitMapValue("second", Set.of(), 0L))),
            new SubscribedTopicDescriberImpl(metadata));

        Set<Integer> covered = new HashSet<>();
        assignment.members().forEach((id, assigned) -> {
            assertTrue(assigned.partitions().getOrDefault(SECOND_TOPIC, Set.of()).isEmpty());
            Set<Integer> partitions = assigned.partitions().getOrDefault(FIRST_TOPIC, Set.of());
            assertTrue(Set.of(0).containsAll(partitions));
            covered.addAll(partitions);
        });
        assertEquals(Set.of(0), covered);
    }

    @ParameterizedTest
    @EnumSource(SubscriptionType.class)
    void uniformAssignmentKeepsRetainedOwnershipAndCoversTheRemainingPartitionsOnce(SubscriptionType subscriptionType) {
        // The first topic shrinks from six partitions to three.
        Map<String, MemberSubscriptionAndAssignmentImpl> members = new LinkedHashMap<>();
        members.put("a", member(Set.of(FIRST_TOPIC), Map.of(FIRST_TOPIC, Set.of(0, 1))));
        members.put("b", member(Set.of(FIRST_TOPIC), Map.of(FIRST_TOPIC, Set.of(2, 3))));
        if (subscriptionType == HOMOGENEOUS) {
            members.put("c", member(Set.of(FIRST_TOPIC), Map.of(FIRST_TOPIC, Set.of(4, 5))));
        } else {
            members.put("c", member(Set.of(FIRST_TOPIC, SECOND_TOPIC),
                Map.of(FIRST_TOPIC, Set.of(4, 5), SECOND_TOPIC, Set.of(0, 1))));
        }
        var metadata = new MetadataImageBuilder().addTopic(FIRST_TOPIC, "first", 3)
            .addTopic(SECOND_TOPIC, "second", 2).buildCoordinatorMetadataImage();

        GroupAssignment assignment = new UniformAssignor().assign(
            new GroupSpecImpl.ConsumerGroupSpec(metadata, members, subscriptionType), new SubscribedTopicDescriberImpl(metadata));

        assertEquals(Map.of(0, 1, 1, 1, 2, 1), ownerCounts(assignment, FIRST_TOPIC));
        // Partition 2 stays with its owner, and the owner of the partitions 0 and 1 keeps at least one of them.
        assertTrue(partitions(assignment, "b", FIRST_TOPIC).contains(2));
        assertFalse(partitions(assignment, "a", FIRST_TOPIC).isEmpty());
        assertTrue(Set.of(0, 1).containsAll(partitions(assignment, "a", FIRST_TOPIC)));
        if (subscriptionType == HOMOGENEOUS) {
            // Three partitions for three members: the member that owned only removed partitions receives one.
            assignment.members().forEach((id, assigned) ->
                assertEquals(1, assigned.partitions().getOrDefault(FIRST_TOPIC, Set.of()).size(), "Partitions of " + id));
        } else {
            assertEquals(Set.of(0, 1), partitions(assignment, "c", SECOND_TOPIC));
        }
    }

    @ParameterizedTest
    @EnumSource(SubscriptionType.class)
    void uniformAssignmentGivesRetainedPartitionsToAMemberThatOwnedOnlyRemovedOnes(SubscriptionType subscriptionType) {
        // The first topic shrinks from four partitions to two.
        Map<String, MemberSubscriptionAndAssignmentImpl> members = new LinkedHashMap<>();
        members.put("a", member(Set.of(FIRST_TOPIC), Map.of(FIRST_TOPIC, Set.of(0, 1))));
        members.put("b", member(Set.of(FIRST_TOPIC), Map.of(FIRST_TOPIC, Set.of(2, 3))));
        if (subscriptionType == HETEROGENEOUS) {
            members.put("c", member(Set.of(SECOND_TOPIC), Map.of(SECOND_TOPIC, Set.of(0))));
        }
        var metadata = new MetadataImageBuilder().addTopic(FIRST_TOPIC, "first", 2)
            .addTopic(SECOND_TOPIC, "second", 1).buildCoordinatorMetadataImage();

        GroupAssignment assignment = new UniformAssignor().assign(
            new GroupSpecImpl.ConsumerGroupSpec(metadata, members, subscriptionType), new SubscribedTopicDescriberImpl(metadata));

        assertEquals(Map.of(0, 1, 1, 1), ownerCounts(assignment, FIRST_TOPIC));
        assertEquals(1, partitions(assignment, "a", FIRST_TOPIC).size());
        assertEquals(1, partitions(assignment, "b", FIRST_TOPIC).size());
        if (subscriptionType == HETEROGENEOUS) {
            assertEquals(Map.of(SECOND_TOPIC, Set.of(0)), assignment.members().get("c").partitions());
        }
    }

    @ParameterizedTest
    @MethodSource("assignors")
    void shrinkToOnePartitionLeavesExactlyOneConsumerOwner(PartitionAssignor assignor, SubscriptionType subscriptionType) {
        Map<String, MemberSubscriptionAndAssignmentImpl> members = new LinkedHashMap<>();
        members.put("a", member(Set.of(FIRST_TOPIC), Map.of(FIRST_TOPIC, Set.of(0, 1))));
        members.put("b", member(Set.of(FIRST_TOPIC), Map.of(FIRST_TOPIC, Set.of(2, 3))));
        if (subscriptionType == HETEROGENEOUS) {
            members.put("c", member(Set.of(SECOND_TOPIC), Map.of(SECOND_TOPIC, Set.of(0))));
        }
        var metadata = new MetadataImageBuilder().addTopic(FIRST_TOPIC, "first", 1)
            .addTopic(SECOND_TOPIC, "second", 1).buildCoordinatorMetadataImage();
        GroupSpec groupSpec = assignor instanceof SimpleAssignor
            ? new GroupSpecImpl.ShareGroupSpec(metadata, members, subscriptionType, Map.of(
                FIRST_TOPIC, new InitMapValue("first", Set.of(0), 0L),
                SECOND_TOPIC, new InitMapValue("second", Set.of(0), 0L)))
            : new GroupSpecImpl.ConsumerGroupSpec(metadata, members, subscriptionType);

        GroupAssignment assignment = assignor.assign(groupSpec, new SubscribedTopicDescriberImpl(metadata));

        Map<Integer, Integer> owners = ownerCounts(assignment, FIRST_TOPIC);
        assertEquals(Set.of(0), owners.keySet());
        if (!(assignor instanceof SimpleAssignor)) {
            assertEquals(1, owners.get(0));
        }
        if (assignor instanceof UniformAssignor) {
            // The member that owned the remaining partition keeps it.
            assertEquals(Set.of(0), partitions(assignment, "a", FIRST_TOPIC));
            assertEquals(Set.of(), partitions(assignment, "b", FIRST_TOPIC));
        }
    }

    @ParameterizedTest
    @MethodSource("assignors")
    void partitionIdsThatExistAgainAreAssigned(PartitionAssignor assignor, SubscriptionType subscriptionType) {
        // The first topic shrank from four partitions to two and has grown to four again.
        Map<String, MemberSubscriptionAndAssignmentImpl> members = new LinkedHashMap<>();
        members.put("a", member(Set.of(FIRST_TOPIC), Map.of(FIRST_TOPIC, Set.of(0))));
        members.put("b", member(Set.of(FIRST_TOPIC), Map.of(FIRST_TOPIC, Set.of(1))));
        if (subscriptionType == HETEROGENEOUS) {
            members.put("c", member(Set.of(SECOND_TOPIC), Map.of(SECOND_TOPIC, Set.of(0))));
        }
        var metadata = new MetadataImageBuilder().addTopic(FIRST_TOPIC, "first", 4)
            .addTopic(SECOND_TOPIC, "second", 1).buildCoordinatorMetadataImage();
        GroupSpec groupSpec = assignor instanceof SimpleAssignor
            ? new GroupSpecImpl.ShareGroupSpec(metadata, members, subscriptionType, Map.of(
                FIRST_TOPIC, new InitMapValue("first", Set.of(0, 1, 2, 3), 0L, Map.of(2, 4, 3, 6)),
                SECOND_TOPIC, new InitMapValue("second", Set.of(0), 0L)))
            : new GroupSpecImpl.ConsumerGroupSpec(metadata, members, subscriptionType);

        GroupAssignment assignment = assignor.assign(groupSpec, new SubscribedTopicDescriberImpl(metadata));

        Map<Integer, Integer> owners = ownerCounts(assignment, FIRST_TOPIC);
        assertEquals(Set.of(0, 1, 2, 3), owners.keySet());
        if (!(assignor instanceof SimpleAssignor)) {
            assertEquals(Map.of(0, 1, 1, 1, 2, 1, 3, 1), owners);
            assertEquals(2, partitions(assignment, "a", FIRST_TOPIC).size());
            assertEquals(2, partitions(assignment, "b", FIRST_TOPIC).size());
        }
        if (assignor instanceof UniformAssignor) {
            assertTrue(partitions(assignment, "a", FIRST_TOPIC).contains(0));
            assertTrue(partitions(assignment, "b", FIRST_TOPIC).contains(1));
        }
    }

    @ParameterizedTest
    @EnumSource(SubscriptionType.class)
    void shareAssignmentAfterAShrinkHoldsOnlyRetainedPartitionsAndCoversThemAll(SubscriptionType subscriptionType) {
        // Both topics shrink to two partitions, and the initialization state has been cleaned up accordingly.
        Map<String, MemberSubscriptionAndAssignmentImpl> members = new LinkedHashMap<>();
        members.put("a", member(Set.of(FIRST_TOPIC, SECOND_TOPIC),
            Map.of(FIRST_TOPIC, Set.of(0, 1, 2, 3), SECOND_TOPIC, Set.of(2, 3))));
        members.put("b", member(subscriptionType == HOMOGENEOUS ? Set.of(FIRST_TOPIC, SECOND_TOPIC) : Set.of(SECOND_TOPIC),
            Map.of(SECOND_TOPIC, Set.of(3))));
        members.put("c", member(subscriptionType == HOMOGENEOUS ? Set.of(FIRST_TOPIC, SECOND_TOPIC) : Set.of(FIRST_TOPIC),
            Map.of(FIRST_TOPIC, Set.of(2, 3))));
        var metadata = new MetadataImageBuilder().addTopic(FIRST_TOPIC, "first", 2)
            .addTopic(SECOND_TOPIC, "second", 2).buildCoordinatorMetadataImage();

        GroupAssignment assignment = new SimpleAssignor().assign(new GroupSpecImpl.ShareGroupSpec(metadata, members,
            subscriptionType, Map.of(
                FIRST_TOPIC, new InitMapValue("first", Set.of(0, 1), 0L),
                SECOND_TOPIC, new InitMapValue("second", Set.of(0, 1), 0L))),
            new SubscribedTopicDescriberImpl(metadata));

        assertEquals(Set.of(0, 1), ownerCounts(assignment, FIRST_TOPIC).keySet());
        assertEquals(Set.of(0, 1), ownerCounts(assignment, SECOND_TOPIC).keySet());
        assignment.members().forEach((id, assigned) -> {
            assertTrue(members.get(id).subscribedTopicIds().containsAll(assigned.partitions().keySet()));
            // A member that owned only removed partitions is not left without partitions.
            assertFalse(assigned.partitions().isEmpty(), "Partitions of " + id);
        });
    }

    @ParameterizedTest
    @EnumSource(SubscriptionType.class)
    void sharePartitionWhoseIdExistsAgainIsAssignedOnlyOnceItIsInitializedAgain(SubscriptionType subscriptionType) {
        // Partition 2 of the first topic was removed and created again. The members owned it before.
        Map<String, MemberSubscriptionAndAssignmentImpl> members = new LinkedHashMap<>();
        members.put("a", member(Set.of(FIRST_TOPIC, SECOND_TOPIC), Map.of(FIRST_TOPIC, Set.of(0, 2))));
        members.put("b", member(subscriptionType == HOMOGENEOUS ? Set.of(FIRST_TOPIC, SECOND_TOPIC) : Set.of(FIRST_TOPIC),
            Map.of(FIRST_TOPIC, Set.of(1, 2))));
        var metadata = new MetadataImageBuilder().addTopic(FIRST_TOPIC, "first", 3)
            .addTopic(SECOND_TOPIC, "second", 1).buildCoordinatorMetadataImage();

        // The coordinator dropped the partition from the initialization state to initialize it again.
        GroupAssignment beforeInitialization = new SimpleAssignor().assign(new GroupSpecImpl.ShareGroupSpec(metadata, members,
            subscriptionType, Map.of(
                FIRST_TOPIC, new InitMapValue("first", Set.of(0, 1), 0L),
                SECOND_TOPIC, new InitMapValue("second", Set.of(0), 0L))),
            new SubscribedTopicDescriberImpl(metadata));
        assertEquals(Set.of(0, 1), ownerCounts(beforeInitialization, FIRST_TOPIC).keySet());

        GroupAssignment afterInitialization = new SimpleAssignor().assign(new GroupSpecImpl.ShareGroupSpec(metadata, members,
            subscriptionType, Map.of(
                FIRST_TOPIC, new InitMapValue("first", Set.of(0, 1, 2), 0L, Map.of(2, 5)),
                SECOND_TOPIC, new InitMapValue("second", Set.of(0), 0L))),
            new SubscribedTopicDescriberImpl(metadata));
        assertEquals(Set.of(0, 1, 2), ownerCounts(afterInitialization, FIRST_TOPIC).keySet());
    }

    private static Map<Integer, Integer> ownerCounts(GroupAssignment assignment, Uuid topicId) {
        Map<Integer, Integer> counts = new HashMap<>();
        assignment.members().forEach((id, assigned) -> assigned.partitions().getOrDefault(topicId, Set.of())
            .forEach(partition -> counts.merge(partition, 1, Integer::sum)));
        return counts;
    }

    private static Set<Integer> partitions(GroupAssignment assignment, String memberId, Uuid topicId) {
        return assignment.members().get(memberId).partitions().getOrDefault(topicId, Set.of());
    }

    private static MemberSubscriptionAndAssignmentImpl member(Set<Uuid> topics, Map<Uuid, Set<Integer>> assignment) {
        return new MemberSubscriptionAndAssignmentImpl(Optional.empty(), Optional.empty(), topics, new Assignment(assignment));
    }
}
