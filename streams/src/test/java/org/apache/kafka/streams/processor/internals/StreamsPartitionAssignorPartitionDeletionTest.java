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
package org.apache.kafka.streams.processor.internals;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor.Assignment;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor.GroupSubscription;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor.Subscription;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.StreamsConfig.InternalConfig;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.assignment.ProcessId;
import org.apache.kafka.streams.processor.internals.assignment.AssignmentInfo;
import org.apache.kafka.streams.processor.internals.assignment.AssignorError;
import org.apache.kafka.streams.processor.internals.assignment.ReferenceContainer;
import org.apache.kafka.test.MockApiProcessorSupplier;
import org.apache.kafka.test.MockClientSupplier;
import org.apache.kafka.test.MockInternalTopicManager;
import org.apache.kafka.test.MockKeyValueStoreBuilder;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.apache.kafka.streams.processor.internals.assignment.AssignmentTestUtils.EMPTY_CLIENT_TAGS;
import static org.apache.kafka.streams.processor.internals.assignment.AssignmentTestUtils.EMPTY_TASKS;
import static org.apache.kafka.streams.processor.internals.assignment.AssignmentTestUtils.PID_1;
import static org.apache.kafka.streams.processor.internals.assignment.AssignmentTestUtils.PID_2;
import static org.apache.kafka.streams.processor.internals.assignment.AssignmentTestUtils.TASK_0_0;
import static org.apache.kafka.streams.processor.internals.assignment.AssignmentTestUtils.TASK_0_1;
import static org.apache.kafka.streams.processor.internals.assignment.AssignmentTestUtils.TASK_0_2;
import static org.apache.kafka.streams.processor.internals.assignment.AssignmentTestUtils.TASK_0_3;
import static org.apache.kafka.streams.processor.internals.assignment.AssignmentTestUtils.createMockAdminClientForAssignor;
import static org.apache.kafka.streams.processor.internals.assignment.AssignmentTestUtils.getInfo;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Assignments of the classic protocol's {@link StreamsPartitionAssignor} for a group whose members still report
 * partitions and tasks of source partitions that have been removed, or see a removed partition ID again.
 */
public class StreamsPartitionAssignorPartitionDeletionTest {
    private static final String APPLICATION_ID = "assignor-partition-deletion-test";
    private static final String CHANGELOG = APPLICATION_ID + "-store-changelog";
    private static final Node NODE = new Node(0, "node0", 1);
    private static final String FIRST_CONSUMER = "consumer1";
    private static final String SECOND_CONSUMER = "consumer2";

    private final StreamsPartitionAssignor partitionAssignor = new StreamsPartitionAssignor();
    private final InternalTopologyBuilder builder = new InternalTopologyBuilder();
    private final MockTime time = new MockTime();
    private final ReferenceContainer referenceContainer = new ReferenceContainer();
    private MockInternalTopicManager internalTopicManager;

    private static TopicPartition partition(final String topic, final int partition) {
        return new TopicPartition(topic, partition);
    }

    private static Cluster cluster(final Map<String, Integer> partitionCounts) {
        final List<PartitionInfo> partitions = new ArrayList<>();
        for (final Map.Entry<String, Integer> entry : partitionCounts.entrySet()) {
            for (int partition = 0; partition < entry.getValue(); partition++) {
                partitions.add(new PartitionInfo(entry.getKey(), partition, NODE, new Node[] {NODE}, new Node[] {NODE}));
            }
        }
        return new Cluster("cluster", Collections.singletonList(NODE), partitions, Collections.emptySet(), Collections.emptySet());
    }

    private static Map<String, Integer> counts(final String topic, final int partitions) {
        return Collections.singletonMap(topic, partitions);
    }

    private static Map<String, Integer> counts(final String first, final int firstPartitions,
                                               final String second, final int secondPartitions) {
        final Map<String, Integer> counts = new HashMap<>();
        counts.put(first, firstPartitions);
        counts.put(second, secondPartitions);
        return counts;
    }

    private void statelessTopology(final String... topics) {
        builder.addSource(null, "source", null, null, null, topics);
        builder.addProcessor("processor", new MockApiProcessorSupplier<>(), "source");
    }

    private void statefulTopology(final String topic) {
        statelessTopology(topic);
        builder.addStateStore(new MockKeyValueStoreBuilder("store", false), "processor");
    }

    /**
     * Configure the assignor of the group leader.
     *
     * @param changelogPartitions the partitions of the changelog topic of a stateful topology, which exists already
     */
    @SuppressWarnings("unchecked")
    private void configureAssignor(final int standbyReplicas, final int changelogPartitions) {
        final Map<String, Object> streamsProperties = new HashMap<>();
        streamsProperties.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        streamsProperties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:8080");
        streamsProperties.put(StreamsConfig.NUM_STANDBY_REPLICAS_CONFIG, standbyReplicas);

        final TopologyMetadata topologyMetadata = new TopologyMetadata(builder, new StreamsConfig(streamsProperties));
        builder.setApplicationId(APPLICATION_ID);
        topologyMetadata.buildAndRewriteTopology();
        final TaskManager taskManager = mock(TaskManager.class);
        when(taskManager.topologyMetadata()).thenReturn(topologyMetadata);
        when(taskManager.processId()).thenReturn(PID_1);

        final Map<TopicPartition, Long> changelogEndOffsets = new HashMap<>();
        for (int changelogPartition = 0; changelogPartition < changelogPartitions; changelogPartition++) {
            changelogEndOffsets.put(new TopicPartition(CHANGELOG, changelogPartition), 10L);
        }
        final Admin admin = createMockAdminClientForAssignor(changelogEndOffsets, changelogPartitions > 0);

        referenceContainer.mainConsumer = mock(Consumer.class);
        referenceContainer.adminClient = admin;
        referenceContainer.taskManager = taskManager;
        referenceContainer.streamsMetadataState = mock(StreamsMetadataState.class);
        referenceContainer.time = time;
        referenceContainer.clientTags = EMPTY_CLIENT_TAGS;
        final Map<String, Object> assignorProperties = new HashMap<>(streamsProperties);
        assignorProperties.put(InternalConfig.REFERENCE_CONTAINER_PARTITION_ASSIGNOR, referenceContainer);
        partitionAssignor.configure(assignorProperties);

        final MockClientSupplier clientSupplier = new MockClientSupplier();
        internalTopicManager = new MockInternalTopicManager(time, new StreamsConfig(streamsProperties), clientSupplier.restoreConsumer, false);
        partitionAssignor.setInternalTopicManager(internalTopicManager);
    }

    private static Subscription subscription(final List<String> topics, final ProcessId processId, final Set<TaskId> activeTasks,
                                             final Set<TaskId> standbyTasks, final TopicPartition... ownedPartitions) {
        return new Subscription(topics, getInfo(processId, activeTasks, standbyTasks).encode(), Arrays.asList(ownedPartitions));
    }

    private Map<String, Assignment> assign(final Cluster metadata, final Map<String, Subscription> subscriptions) {
        return partitionAssignor.assign(metadata, new GroupSubscription(subscriptions)).groupAssignment();
    }

    private static AssignmentInfo info(final Assignment assignment) {
        final AssignmentInfo info = AssignmentInfo.decode(assignment.userData());
        assertEquals(AssignorError.NONE.code(), info.errCode());
        return info;
    }

    private static Set<TaskId> activeTasks(final Map<String, Assignment> assignments) {
        final Set<TaskId> tasks = new TreeSet<>();
        assignments.values().forEach(assignment -> tasks.addAll(info(assignment).activeTasks()));
        return tasks;
    }

    private static Set<TaskId> standbyTasks(final Map<String, Assignment> assignments) {
        final Set<TaskId> tasks = new TreeSet<>();
        assignments.values().forEach(assignment -> tasks.addAll(info(assignment).standbyTasks().keySet()));
        return tasks;
    }

    private static Set<TopicPartition> partitions(final Map<String, Assignment> assignments) {
        final Set<TopicPartition> partitions = new HashSet<>();
        assignments.values().forEach(assignment -> partitions.addAll(assignment.partitions()));
        return partitions;
    }

    @Test
    public void shouldNotAssignRemovedPartitionsThatAMemberStillOwns() {
        statelessTopology("topic");
        configureAssignor(0, 0);
        final Map<String, Subscription> subscriptions = new HashMap<>();
        subscriptions.put(FIRST_CONSUMER, subscription(Collections.singletonList("topic"), PID_1,
            Set.of(TASK_0_0, TASK_0_1, TASK_0_2, TASK_0_3), EMPTY_TASKS,
            partition("topic", 0), partition("topic", 1), partition("topic", 2), partition("topic", 3)));

        final Map<String, Assignment> assignments = assign(cluster(counts("topic", 2)), subscriptions);

        assertEquals(Set.of(partition("topic", 0), partition("topic", 1)), new HashSet<>(assignments.get(FIRST_CONSUMER).partitions()));
        assertEquals(Arrays.asList(TASK_0_0, TASK_0_1), info(assignments.get(FIRST_CONSUMER)).activeTasks());
        assertEquals(Collections.emptyMap(), info(assignments.get(FIRST_CONSUMER)).standbyTasks());
    }

    @Test
    public void shouldLeaveRemainingTasksWithTheirOwnersWhenPartitionsAreRemoved() {
        statelessTopology("topic");
        configureAssignor(0, 0);
        final List<String> topics = Collections.singletonList("topic");
        final Map<String, Subscription> subscriptions = new HashMap<>();
        subscriptions.put(FIRST_CONSUMER, subscription(topics, PID_1, Set.of(TASK_0_0, TASK_0_2), EMPTY_TASKS,
            partition("topic", 0), partition("topic", 2)));
        subscriptions.put(SECOND_CONSUMER, subscription(topics, PID_2, Set.of(TASK_0_1, TASK_0_3), EMPTY_TASKS,
            partition("topic", 1), partition("topic", 3)));

        final Map<String, Assignment> assignments = assign(cluster(counts("topic", 2)), subscriptions);

        // Each member keeps the task whose partition remains, so nothing has to be revoked from a member for
        // another one, and no follow-up rebalance is needed.
        assertEquals(Collections.singletonList(partition("topic", 0)), assignments.get(FIRST_CONSUMER).partitions());
        assertEquals(Collections.singletonList(partition("topic", 1)), assignments.get(SECOND_CONSUMER).partitions());
        assertEquals(Collections.singletonList(TASK_0_0), info(assignments.get(FIRST_CONSUMER)).activeTasks());
        assertEquals(Collections.singletonList(TASK_0_1), info(assignments.get(SECOND_CONSUMER)).activeTasks());
        assertEquals(Long.MAX_VALUE, info(assignments.get(FIRST_CONSUMER)).nextRebalanceMs());
        assertEquals(Long.MAX_VALUE, info(assignments.get(SECOND_CONSUMER)).nextRebalanceMs());
    }

    @Test
    public void shouldAssignEveryRemainingTaskWhenOneMemberOwnedOnlyRemovedPartitions() {
        statelessTopology("topic");
        configureAssignor(0, 0);
        final List<String> topics = Collections.singletonList("topic");
        final Map<String, Subscription> subscriptions = new HashMap<>();
        subscriptions.put(FIRST_CONSUMER, subscription(topics, PID_1, Set.of(TASK_0_0, TASK_0_1), EMPTY_TASKS,
            partition("topic", 0), partition("topic", 1)));
        subscriptions.put(SECOND_CONSUMER, subscription(topics, PID_2, Set.of(TASK_0_2, TASK_0_3), EMPTY_TASKS,
            partition("topic", 2), partition("topic", 3)));

        final Map<String, Assignment> assignments = assign(cluster(counts("topic", 2)), subscriptions);

        // Whatever the balance, no member is given a removed partition, and only remaining tasks are placed. A
        // remaining task that moves to the other member is left out of this assignment, because its partition has
        // to be revoked first, and is placed by the rebalance that follows.
        final Set<TaskId> activeTasks = activeTasks(assignments);
        assertFalse(activeTasks.isEmpty());
        assertTrue(Set.of(TASK_0_0, TASK_0_1).containsAll(activeTasks), "Assigned " + activeTasks);
        if (!activeTasks.equals(Set.of(TASK_0_0, TASK_0_1))) {
            assertTrue(assignments.values().stream().anyMatch(assignment -> info(assignment).nextRebalanceMs() == 0L),
                "A task that awaits revocation must be followed by another rebalance");
        }
        final Set<TopicPartition> assigned = partitions(assignments);
        assertFalse(assigned.contains(partition("topic", 2)), "Assigned " + assigned);
        assertFalse(assigned.contains(partition("topic", 3)), "Assigned " + assigned);
        assertTrue(Set.of(partition("topic", 0), partition("topic", 1)).containsAll(assigned), "Assigned " + assigned);
    }

    /**
     * The subscription with which a member joins the rebalance that follows the given assignment: it owns what it
     * was assigned, having revoked the rest.
     */
    private static Subscription followUpSubscription(final List<String> topics, final ProcessId processId, final Assignment assignment) {
        final AssignmentInfo info = info(assignment);
        return new Subscription(topics,
            getInfo(processId, new HashSet<>(info.activeTasks()), new HashSet<>(info.standbyTasks().keySet())).encode(),
            assignment.partitions());
    }

    private static boolean followUpRebalanceRequested(final Map<String, Assignment> assignments) {
        return assignments.values().stream().anyMatch(assignment -> info(assignment).nextRebalanceMs() == 0L);
    }

    private static void assertNoPartitionAssignedTwice(final Map<String, Assignment> assignments) {
        final List<TopicPartition> assigned = new ArrayList<>();
        assignments.values().forEach(assignment -> assigned.addAll(assignment.partitions()));
        assertEquals(assigned.size(), new HashSet<>(assigned).size(), "A partition was assigned to two members: " + assigned);
    }

    @Test
    public void shouldPlaceEveryRemainingTaskInTheRebalanceThatFollowsWhenOneMemberOwnedOnlyRemovedPartitions() {
        statelessTopology("topic");
        configureAssignor(0, 0);
        final List<String> topics = Collections.singletonList("topic");
        final Map<String, Subscription> subscriptions = new HashMap<>();
        subscriptions.put(FIRST_CONSUMER, subscription(topics, PID_1, Set.of(TASK_0_0, TASK_0_1), EMPTY_TASKS,
            partition("topic", 0), partition("topic", 1)));
        subscriptions.put(SECOND_CONSUMER, subscription(topics, PID_2, Set.of(TASK_0_2, TASK_0_3), EMPTY_TASKS,
            partition("topic", 2), partition("topic", 3)));
        final Cluster shrunk = cluster(counts("topic", 2));

        final Map<String, Assignment> first = assign(shrunk, subscriptions);
        assertNoPartitionAssignedTwice(first);

        // Each member rejoins with what it was assigned. The member that owned the removed partitions has given
        // them up, and a task that awaited its revocation from the other member can now be placed.
        final Map<String, Subscription> followUp = new HashMap<>();
        followUp.put(FIRST_CONSUMER, followUpSubscription(topics, PID_1, first.get(FIRST_CONSUMER)));
        followUp.put(SECOND_CONSUMER, followUpSubscription(topics, PID_2, first.get(SECOND_CONSUMER)));
        final Map<String, Assignment> second = assign(shrunk, followUp);

        assertEquals(Set.of(TASK_0_0, TASK_0_1), activeTasks(second));
        assertEquals(Set.of(partition("topic", 0), partition("topic", 1)), partitions(second));
        assertNoPartitionAssignedTwice(second);
        assertFalse(followUpRebalanceRequested(second), "The assignment must be stable after the follow-up rebalance");
        // A task that was assigned in the first rebalance stays where it was put.
        assertTrue(second.get(FIRST_CONSUMER).partitions().containsAll(first.get(FIRST_CONSUMER).partitions()));
        assertTrue(second.get(SECOND_CONSUMER).partitions().containsAll(first.get(SECOND_CONSUMER).partitions()));
    }

    @Test
    public void shouldAssignThreadsOfOneInstanceOfWhichOneOwnedOnlyRemovedPartitions() {
        statelessTopology("topic");
        configureAssignor(0, 0);
        final List<String> topics = Collections.singletonList("topic");
        final Map<String, Subscription> subscriptions = new HashMap<>();
        // Both consumers belong to the same instance, so its previous ownership mixes remaining and removed partitions.
        subscriptions.put(FIRST_CONSUMER, subscription(topics, PID_1, Set.of(TASK_0_0, TASK_0_1, TASK_0_2, TASK_0_3), EMPTY_TASKS,
            partition("topic", 0), partition("topic", 1)));
        subscriptions.put(SECOND_CONSUMER, subscription(topics, PID_1, Set.of(TASK_0_0, TASK_0_1, TASK_0_2, TASK_0_3), EMPTY_TASKS,
            partition("topic", 2), partition("topic", 3)));
        final Cluster shrunk = cluster(counts("topic", 2));

        final Map<String, Assignment> first = assign(shrunk, subscriptions);

        final Set<TaskId> activeTasks = activeTasks(first);
        assertFalse(activeTasks.isEmpty());
        assertTrue(Set.of(TASK_0_0, TASK_0_1).containsAll(activeTasks), "Assigned " + activeTasks);
        assertTrue(Set.of(partition("topic", 0), partition("topic", 1)).containsAll(partitions(first)), "Assigned " + partitions(first));
        assertNoPartitionAssignedTwice(first);
        if (!activeTasks.equals(Set.of(TASK_0_0, TASK_0_1))) {
            assertTrue(followUpRebalanceRequested(first), "A task that awaits revocation must be followed by another rebalance");
        }

        final Map<String, Subscription> followUp = new HashMap<>();
        followUp.put(FIRST_CONSUMER, followUpSubscription(topics, PID_1, first.get(FIRST_CONSUMER)));
        followUp.put(SECOND_CONSUMER, followUpSubscription(topics, PID_1, first.get(SECOND_CONSUMER)));
        final Map<String, Assignment> second = assign(shrunk, followUp);

        assertEquals(Set.of(TASK_0_0, TASK_0_1), activeTasks(second));
        assertEquals(Set.of(partition("topic", 0), partition("topic", 1)), partitions(second));
        assertNoPartitionAssignedTwice(second);
        assertFalse(followUpRebalanceRequested(second), "The assignment must be stable after the follow-up rebalance");
    }

    @Test
    public void shouldAssignMembersThatOwnRemainingAndRemovedPartitionsOfSeveralTopics() {
        statelessTopology("first", "second");
        configureAssignor(0, 0);
        final List<String> topics = Arrays.asList("first", "second");
        final Map<String, Subscription> subscriptions = new HashMap<>();
        subscriptions.put(FIRST_CONSUMER, subscription(topics, PID_1, Set.of(TASK_0_0, TASK_0_2), EMPTY_TASKS,
            partition("first", 0), partition("second", 0), partition("first", 2), partition("second", 2)));
        subscriptions.put(SECOND_CONSUMER, subscription(topics, PID_2, Set.of(TASK_0_1, TASK_0_3), EMPTY_TASKS,
            partition("first", 1), partition("second", 1), partition("first", 3), partition("second", 3)));

        // The first topic keeps two partitions and the second one three, so the task 0_2 stays with one partition
        // and the task 0_3 goes.
        final Map<String, Assignment> assignments = assign(cluster(counts("first", 2, "second", 3)), subscriptions);

        assertEquals(Set.of(TASK_0_0, TASK_0_1, TASK_0_2), activeTasks(assignments));
        assertEquals(Set.of(partition("first", 0), partition("second", 0), partition("second", 2)),
            new HashSet<>(assignments.get(FIRST_CONSUMER).partitions()));
        assertEquals(Set.of(partition("first", 1), partition("second", 1)),
            new HashSet<>(assignments.get(SECOND_CONSUMER).partitions()));
        assertFalse(followUpRebalanceRequested(assignments), "Every remaining task stays with its owner");
    }

    @Test
    public void shouldAssignStatefulTasksWhenOneMemberOwnedOnlyRemovedPartitionsAndHasStateOfTheRemainingTasks() {
        statefulTopology("topic");
        configureAssignor(1, 4);
        final List<String> topics = Collections.singletonList("topic");
        final Map<String, Subscription> subscriptions = new HashMap<>();
        // The second instance is active for the removed partitions only, and it reports the offset sums of its
        // tasks: the removed ones as active, and the remaining ones, for which it is the standby.
        subscriptions.put(FIRST_CONSUMER, subscription(topics, PID_1, Set.of(TASK_0_0, TASK_0_1), Set.of(TASK_0_2, TASK_0_3),
            partition("topic", 0), partition("topic", 1)));
        subscriptions.put(SECOND_CONSUMER, subscription(topics, PID_2, Set.of(TASK_0_2, TASK_0_3), Set.of(TASK_0_0, TASK_0_1),
            partition("topic", 2), partition("topic", 3)));
        final Cluster shrunk = cluster(counts("topic", 2));

        final Map<String, Assignment> first = assign(shrunk, subscriptions);

        final Set<TaskId> remaining = Set.of(TASK_0_0, TASK_0_1);
        assertFalse(activeTasks(first).isEmpty());
        assertTrue(remaining.containsAll(activeTasks(first)), "Active " + activeTasks(first));
        assertTrue(remaining.containsAll(standbyTasks(first)), "Standby " + standbyTasks(first));
        assertTrue(Set.of(partition("topic", 0), partition("topic", 1)).containsAll(partitions(first)), "Assigned " + partitions(first));
        assertNoPartitionAssignedTwice(first);
        assertEquals(Collections.singletonMap(CHANGELOG, 2), internalTopicManager.readyTopics);
        if (!activeTasks(first).equals(remaining)) {
            assertTrue(followUpRebalanceRequested(first), "A task that awaits revocation must be followed by another rebalance");
        }

        final Map<String, Subscription> followUp = new HashMap<>();
        followUp.put(FIRST_CONSUMER, followUpSubscription(topics, PID_1, first.get(FIRST_CONSUMER)));
        followUp.put(SECOND_CONSUMER, followUpSubscription(topics, PID_2, first.get(SECOND_CONSUMER)));
        final Map<String, Assignment> second = assign(shrunk, followUp);

        assertEquals(remaining, activeTasks(second));
        assertEquals(remaining, standbyTasks(second));
        assertEquals(Set.of(partition("topic", 0), partition("topic", 1)), partitions(second));
        assertNoPartitionAssignedTwice(second);
        // No member is both the active and the standby host of a task.
        for (final Assignment assignment : second.values()) {
            final Set<TaskId> standby = new HashSet<>(info(assignment).standbyTasks().keySet());
            standby.retainAll(info(assignment).activeTasks());
            assertEquals(Collections.emptySet(), standby);
        }
    }

    @Test
    public void shouldNotAssignStandbyTasksOfRemovedPartitionsToMemberThatOnlyHadStandbyTasks() {
        statefulTopology("topic");
        configureAssignor(1, 3);
        final List<String> topics = Collections.singletonList("topic");
        final Map<String, Subscription> subscriptions = new HashMap<>();
        subscriptions.put(FIRST_CONSUMER, subscription(topics, PID_1, Set.of(TASK_0_0, TASK_0_1, TASK_0_2), EMPTY_TASKS,
            partition("topic", 0), partition("topic", 1), partition("topic", 2)));
        subscriptions.put(SECOND_CONSUMER, subscription(topics, PID_2, EMPTY_TASKS, Set.of(TASK_0_0, TASK_0_1, TASK_0_2)));

        final Map<String, Assignment> assignments = assign(cluster(counts("topic", 1)), subscriptions);

        assertTrue(Set.of(TASK_0_0).containsAll(activeTasks(assignments)), "Active " + activeTasks(assignments));
        assertTrue(Set.of(TASK_0_0).containsAll(standbyTasks(assignments)), "Standby " + standbyTasks(assignments));
        assertTrue(Set.of(partition("topic", 0)).containsAll(partitions(assignments)), "Assigned " + partitions(assignments));
        assertEquals(Collections.singletonMap(CHANGELOG, 1), internalTopicManager.readyTopics);
    }

    @Test
    public void shouldAssignTaskOfRecreatedPartitionAgain() {
        statelessTopology("topic");
        configureAssignor(0, 0);
        final Map<String, Subscription> subscriptions = new HashMap<>();
        subscriptions.put(FIRST_CONSUMER, subscription(Collections.singletonList("topic"), PID_1,
            Set.of(TASK_0_0, TASK_0_1), EMPTY_TASKS, partition("topic", 0), partition("topic", 1)));

        final Map<String, Assignment> assignments = assign(cluster(counts("topic", 3)), subscriptions);

        assertEquals(Set.of(partition("topic", 0), partition("topic", 1), partition("topic", 2)),
            new HashSet<>(assignments.get(FIRST_CONSUMER).partitions()));
        assertEquals(Arrays.asList(TASK_0_0, TASK_0_1, TASK_0_2), info(assignments.get(FIRST_CONSUMER)).activeTasks());
    }

    @Test
    public void shouldKeepTaskThatLostOneOfItsPartitionsWithItsOtherPartitions() {
        statelessTopology("first", "second");
        configureAssignor(0, 0);
        final Map<String, Subscription> subscriptions = new HashMap<>();
        subscriptions.put(FIRST_CONSUMER, subscription(Arrays.asList("first", "second"), PID_1,
            Set.of(TASK_0_0, TASK_0_1, TASK_0_2), EMPTY_TASKS,
            partition("first", 0), partition("first", 1), partition("first", 2),
            partition("second", 0), partition("second", 1), partition("second", 2)));

        final Map<String, Assignment> assignments = assign(cluster(counts("first", 1, "second", 3)), subscriptions);

        // Only the first topic shrank: the tasks follow the larger count, and the upper ones read the second topic.
        assertEquals(Set.of(partition("first", 0), partition("second", 0), partition("second", 1), partition("second", 2)),
            new HashSet<>(assignments.get(FIRST_CONSUMER).partitions()));
        assertEquals(Arrays.asList(TASK_0_0, TASK_0_0, TASK_0_1, TASK_0_2), info(assignments.get(FIRST_CONSUMER)).activeTasks());
    }

    @Test
    public void shouldNotAssignActiveOrStandbyTasksOfRemovedPartitionsOfStatefulTopology() {
        statefulTopology("topic");
        configureAssignor(1, 4);
        final List<String> topics = Collections.singletonList("topic");
        final Map<String, Subscription> subscriptions = new HashMap<>();
        subscriptions.put(FIRST_CONSUMER, subscription(topics, PID_1, Set.of(TASK_0_0, TASK_0_2), Set.of(TASK_0_1, TASK_0_3),
            partition("topic", 0), partition("topic", 2)));
        subscriptions.put(SECOND_CONSUMER, subscription(topics, PID_2, Set.of(TASK_0_1, TASK_0_3), Set.of(TASK_0_0, TASK_0_2),
            partition("topic", 1), partition("topic", 3)));

        final Map<String, Assignment> assignments = assign(cluster(counts("topic", 2)), subscriptions);

        assertEquals(Set.of(TASK_0_0, TASK_0_1), activeTasks(assignments));
        assertEquals(Set.of(TASK_0_0, TASK_0_1), standbyTasks(assignments));
        assertEquals(Collections.singletonList(TASK_0_0), info(assignments.get(FIRST_CONSUMER)).activeTasks());
        assertEquals(Collections.singletonList(TASK_0_1), info(assignments.get(SECOND_CONSUMER)).activeTasks());
        assertEquals(Set.of(TASK_0_1), info(assignments.get(FIRST_CONSUMER)).standbyTasks().keySet());
        assertEquals(Set.of(TASK_0_0), info(assignments.get(SECOND_CONSUMER)).standbyTasks().keySet());
        // The changelog is asked for as many partitions as there are tasks left; its surplus partitions stay.
        assertEquals(Collections.singletonMap(CHANGELOG, 2), internalTopicManager.readyTopics);
    }

    @Test
    public void shouldAssignStatefulTaskOfRecreatedPartitionAgain() {
        statefulTopology("topic");
        configureAssignor(1, 3);
        final List<String> topics = Collections.singletonList("topic");
        final Map<String, Subscription> subscriptions = new HashMap<>();
        subscriptions.put(FIRST_CONSUMER, subscription(topics, PID_1, Set.of(TASK_0_0), Set.of(TASK_0_1), partition("topic", 0)));
        subscriptions.put(SECOND_CONSUMER, subscription(topics, PID_2, Set.of(TASK_0_1), Set.of(TASK_0_0), partition("topic", 1)));

        final Map<String, Assignment> assignments = assign(cluster(counts("topic", 3)), subscriptions);

        assertEquals(Set.of(TASK_0_0, TASK_0_1, TASK_0_2), activeTasks(assignments));
        assertEquals(Set.of(TASK_0_0, TASK_0_1, TASK_0_2), standbyTasks(assignments));
        assertEquals(Set.of(partition("topic", 0), partition("topic", 1), partition("topic", 2)), partitions(assignments));
        assertEquals(Collections.singletonMap(CHANGELOG, 3), internalTopicManager.readyTopics);
    }
}
