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
package org.apache.kafka.tools;

import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.CreatePartitionsOptions;
import org.apache.kafka.clients.admin.CreatePartitionsResult;
import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionDrainState;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicaAssignmentException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.internals.KafkaFutureImpl;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@code kafka-topics.sh} for a topic that has draining partitions: {@code --alter --partitions} reopens them and
 * creates partitions, and {@code --describe} shows the drain.
 */
class TopicCommandDrainingTest {
    private static final String TOPIC = "orders";
    private static final Node BROKER = new Node(0, "localhost", 9092);
    private static final Node OTHER_BROKER = new Node(1, "localhost", 9093);
    private static final long WRITE_FENCE_MS = 1_784_124_000_000L;
    private static final long DEADLINE_MS = 1_784_127_600_000L;

    private MockAdminClient admin;
    private TopicCommand.TopicService service;

    /**
     * The topic has five retained partitions, of which IDs 3 and 4 are draining.
     */
    @BeforeEach
    void setup() {
        admin = spy(new MockAdminClient(List.of(BROKER, OTHER_BROKER), BROKER));
        addTopic(TOPIC, 5, 3);
        service = new TopicCommand.TopicService(admin);
        acceptCreatePartitions();
    }

    @AfterEach
    void tearDown() {
        admin.close();
    }

    // ---- reopening and creating

    @ParameterizedTest
    @ValueSource(ints = {4, 5})
    void testTargetWithinTheRetainedCountOnlyReopens(int target) throws Exception {
        service.alterTopic(options("--partitions", Integer.toString(target)));

        NewPartitions request = capturedCreatePartitions().get(TOPIC);
        assertEquals(target, request.totalCount());
        // An empty, non-null assignment list: the controller rejects the request if it would have to create a partition.
        assertEquals(List.of(), request.assignments());
        verify(admin, never()).deletePartitions(anyMap(), any());
    }

    @ParameterizedTest
    @ValueSource(ints = {6, 9})
    void testTargetAboveTheRetainedCountReopensAndCreates(int target) throws Exception {
        service.alterTopic(options("--partitions", Integer.toString(target)));

        NewPartitions request = capturedCreatePartitions().get(TOPIC);
        assertEquals(target, request.totalCount());
        // The controller places the new partitions.
        assertNull(request.assignments());
    }

    @Test
    void testIncreaseOfATopicWithoutDrainingPartitionsCreates() throws Exception {
        addTopic("plain", 4, 4);

        service.alterTopic(options("plain", "--partitions", "6"));

        NewPartitions request = capturedCreatePartitions().get("plain");
        assertEquals(6, request.totalCount());
        assertNull(request.assignments());
    }

    @Test
    void testEqualTargetIsANoOp() {
        String output = captureOutput("--partitions", "3");

        verifyNoMutation();
        assertEquals("Topic 'orders' already has 3 active partitions. No change was made.", output.trim());
    }

    @Test
    void testEqualTargetOfATopicWithoutDrainingPartitionsIsANoOp() {
        addTopic("plain", 4, 4);

        String output = captureOutput("plain", "--partitions", "4");

        verifyNoMutation();
        assertEquals("Topic 'plain' already has 4 active partitions. No change was made.", output.trim());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testPartitionsNeverReducesATopic(int target) {
        ExecutionException exception = assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("--partitions", Integer.toString(target))));

        // The same error type as the controller's rejection of a CreatePartitions request that is not an increase.
        assertInstanceOf(InvalidPartitionsException.class, exception.getCause());
        assertEquals("Topic 'orders' has 3 active partitions, which is higher than the requested " + target +
            ". --partitions cannot reduce the partition count. Use --decrease-partitions-to to delete partitions.",
            exception.getCause().getMessage());
        verifyNoMutation();
    }

    @Test
    void testMistypedTargetDoesNotStartADrain() {
        addTopic("big", 70, 70);

        ExecutionException exception = assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("big", "--partitions", "7")));

        assertInstanceOf(InvalidPartitionsException.class, exception.getCause());
        assertTrue(exception.getCause().getMessage().startsWith("Topic 'big' has 70 active partitions, which is higher than the requested 7."),
            exception.getCause().getMessage());
        verifyNoMutation();
    }

    @Test
    void testOptionsDisableQuotaRetry() throws Exception {
        service.alterTopic(options("--partitions", "5"));

        ArgumentCaptor<CreatePartitionsOptions> options = ArgumentCaptor.forClass(CreatePartitionsOptions.class);
        verify(admin).createPartitions(anyMap(), options.capture());
        assertFalse(options.getValue().shouldRetryOnQuotaViolation());
        assertFalse(options.getValue().validateOnly());
    }

    // ---- reports

    @Test
    void testReportsReopenedPartitions() {
        assertEquals("Reopened partitions 3-4 of topic 'orders'. Their data is retained.",
            captureOutput("--partitions", "5").trim());
    }

    @Test
    void testReportsASingleReopenedPartition() {
        assertEquals("Reopened partition 3 of topic 'orders'. Its data is retained.",
            captureOutput("--partitions", "4").trim());
    }

    @Test
    void testReportsReopenedAndCreatedPartitions() {
        String output = captureOutput("--partitions", "8");

        assertEquals(List.of(
            "Reopened partitions 3-4 of topic 'orders'. Their data is retained.",
            "Created partitions 5-7 of topic 'orders'. They are empty."), output.lines().toList());
    }

    @Test
    void testReportsASingleCreatedPartition() {
        String output = captureOutput("--partitions", "6");

        assertEquals(List.of(
            "Reopened partitions 3-4 of topic 'orders'. Their data is retained.",
            "Created partition 5 of topic 'orders'. It is empty."), output.lines().toList());
    }

    @Test
    void testReportsOnlyCreatedPartitionsWithoutADrain() {
        addTopic("plain", 4, 4);

        assertEquals("Created partitions 4-5 of topic 'plain'. They are empty.",
            captureOutput("plain", "--partitions", "6").trim());
    }

    @Test
    void testNothingIsReportedWhenTheRequestFails() {
        failCreatePartitions(Map.of(TOPIC, new InvalidPartitionsException("rejected")));

        AtomicReference<Throwable> failure = new AtomicReference<>();
        String output = ToolsTestUtils.captureStandardOut(() -> failure.set(assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("--partitions", "5")))));

        assertEquals("", output.trim());
        assertInstanceOf(InvalidPartitionsException.class, failure.get().getCause());
    }

    // ---- the reopen-only guard

    @Test
    void testRemovalDuringTheCommandIsExplained() {
        failCreatePartitions(Map.of(TOPIC, new InvalidReplicaAssignmentException(
            "Attempted to add 2 additional partition(s), but only 0 assignment(s) were specified.")));

        ExecutionException exception = assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("--partitions", "5")));

        assertInstanceOf(InvalidReplicaAssignmentException.class, exception.getCause());
        assertEquals("Partitions of topic 'orders' were removed while this command ran and cannot be reopened. " +
            "Run the command again to create them; they will be empty.", exception.getCause().getMessage());
    }

    @Test
    void testAssignmentErrorOfARequestThatCreatesIsNotRewritten() {
        InvalidReplicaAssignmentException error = new InvalidReplicaAssignmentException("broker 7 is not registered");
        failCreatePartitions(Map.of(TOPIC, error));

        ExecutionException exception = assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("--partitions", "8")));

        assertSame(error, exception.getCause());
    }

    @Test
    void testOtherErrorsOfAReopenAreNotRewritten() {
        TopicAuthorizationException error = new TopicAuthorizationException("not authorized to alter");
        failCreatePartitions(Map.of(TOPIC, error));

        ExecutionException exception = assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("--partitions", "5")));

        assertSame(error, exception.getCause());
    }

    // ---- replica assignment

    @Test
    void testReopenWithMatchingAssignmentSendsNoAssignment() throws Exception {
        service.alterTopic(options("--partitions", "5", "--replica-assignment", "0,0,0,0,0"));

        NewPartitions request = capturedCreatePartitions().get(TOPIC);
        assertEquals(5, request.totalCount());
        assertEquals(List.of(), request.assignments());
    }

    @Test
    void testExpansionSendsOnlyTheAssignmentsOfPartitionsThatDoNotExist() throws Exception {
        service.alterTopic(options("--partitions", "7", "--replica-assignment", "0,0,0,0,0,1,0"));

        NewPartitions request = capturedCreatePartitions().get(TOPIC);
        assertEquals(7, request.totalCount());
        assertEquals(List.of(List.of(1), List.of(0)), request.assignments());
    }

    @Test
    void testReopenRejectsAChangedAssignmentOfAnActivePartition() {
        IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
            () -> service.alterTopic(options("--partitions", "5", "--replica-assignment", "0,1,0,0,0")));

        assertTrue(exception.getMessage().contains("retained partition 'orders-1'"), exception.getMessage());
        verifyNoMutation();
    }

    @Test
    void testReopenRejectsAChangedAssignmentOfADrainingPartition() {
        IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
            () -> service.alterTopic(options("--partitions", "5", "--replica-assignment", "0,0,0,0,1")));

        assertTrue(exception.getMessage().contains("retained partition 'orders-4'"), exception.getMessage());
        verifyNoMutation();
    }

    @ParameterizedTest
    @ValueSource(strings = {"0,0,0,0", "0,0,0,0,0,0"})
    void testReopenRequiresOneAssignmentPerPartitionOfTheTarget(String assignment) {
        IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
            () -> service.alterTopic(options("--partitions", "5", "--replica-assignment", assignment)));

        assertTrue(exception.getMessage().contains("must contain exactly 5 partition assignments"), exception.getMessage());
        verifyNoMutation();
    }

    @Test
    void testReplicaAssignmentRequiresAnIncrease() {
        IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
            () -> service.alterTopic(options("--partitions", "3", "--replica-assignment", "0,0,0")));

        assertEquals("--replica-assignment requires increasing the active partition count", exception.getMessage());
        verifyNoMutation();
    }

    @Test
    void testReplicaAssignmentWithALowerTargetIsRejectedAsAReduction() {
        ExecutionException exception = assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("--partitions", "2", "--replica-assignment", "0,0")));

        assertTrue(exception.getCause().getMessage().contains("--partitions cannot reduce the partition count"),
            exception.getCause().getMessage());
        verifyNoMutation();
    }

    @Test
    void testAssignmentOfExistingPartitionsIsNotCheckedWithoutADrain() throws Exception {
        addTopic("plain", 2, 2);

        // Without draining partitions the entries of existing partitions are ignored, as before this feature.
        service.alterTopic(options("plain", "--partitions", "3", "--replica-assignment", "1,1,0"));

        NewPartitions request = capturedCreatePartitions().get("plain");
        assertEquals(3, request.totalCount());
        assertEquals(List.of(List.of(0)), request.assignments());
    }

    // ---- topic patterns

    @Test
    void testPatternReopensAndCreatesPerTopic() {
        addTopic("orders-eu", 6, 4);
        addTopic("orders-us", 4, 4);
        addTopic("orders-ap", 5, 5);

        String output = captureOutput("orders-.*", "--partitions", "5");

        Map<String, NewPartitions> request = capturedCreatePartitions();
        assertEquals(List.of("orders-eu", "orders-us"), request.keySet().stream().sorted().toList());
        assertEquals(List.of(), request.get("orders-eu").assignments());
        assertNull(request.get("orders-us").assignments());
        assertTrue(output.contains("Reopened partition 4 of topic 'orders-eu'. Its data is retained."), output);
        assertTrue(output.contains("Created partition 4 of topic 'orders-us'. It is empty."), output);
        assertTrue(output.contains("Topic 'orders-ap' already has 5 active partitions. No change was made."), output);
    }

    @Test
    void testPatternIsCheckedCompletelyBeforeAnyRequest() {
        addTopic("orders-eu", 6, 4);
        addTopic("orders-us", 9, 9);

        ExecutionException exception = assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("orders-.*", "--partitions", "5")));

        // The target is below the active count of orders-us, so nothing is sent for orders-eu either.
        assertInstanceOf(InvalidPartitionsException.class, exception.getCause());
        verifyNoMutation();
    }

    @Test
    void testPatternWithAChangedAssignmentOnOneTopicSendsNothing() {
        addTopic("orders-eu", 5, 3);
        admin.addTopic(false, "orders-us", IntStream.range(0, 5).mapToObj(partition -> partition == 2 ?
            new TopicPartitionInfo(partition, OTHER_BROKER, List.of(OTHER_BROKER), List.of(OTHER_BROKER), List.of(), List.of()) :
            partition(partition, 3)).toList(), Map.of());

        assertThrows(IllegalArgumentException.class, () -> service.alterTopic(
            options("orders-.*", "--partitions", "4", "--replica-assignment", "0,0,0,0")));

        verifyNoMutation();
    }

    @Test
    void testPatternReportsAcceptedTopicsWhenAnotherFails() {
        addTopic("orders-eu", 6, 4);
        addTopic("orders-us", 6, 4);
        failCreatePartitions(Map.of("orders-us", new InvalidReplicaAssignmentException("only 0 assignment(s) were specified")));

        AtomicReference<Throwable> failure = new AtomicReference<>();
        String output = ToolsTestUtils.captureStandardOut(() -> failure.set(assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("orders-.*", "--partitions", "5")))));

        assertTrue(output.contains("Reopened partition 4 of topic 'orders-eu'."), output);
        assertFalse(output.contains("of topic 'orders-us'"), output);
        assertTrue(failure.get().getCause().getMessage().startsWith("Partitions of topic 'orders-us' were removed"),
            failure.get().getCause().getMessage());
    }

    // ---- describe

    @Test
    void testDescribeShowsRetainedActiveAndDrainingCounts() {
        String output = captureDescribe(TOPIC);

        assertTrue(output.contains("PartitionCount: 5"), output);
        assertTrue(output.contains("ActivePartitionCount: 3"), output);
        assertTrue(output.contains("DrainingPartitionCount: 2"), output);
    }

    @Test
    void testDescribeOmitsDrainCountsWithoutADrain() {
        addTopic("plain", 4, 4);

        String output = captureDescribe("plain");

        assertTrue(output.contains("PartitionCount: 4"), output);
        assertFalse(output.contains("ActivePartitionCount"), output);
        assertFalse(output.contains("DrainingPartitionCount"), output);
        assertFalse(output.contains("DrainState"), output);
    }

    @Test
    void testDescribeShowsDrainStateAndTimesOfDrainingPartitionsOnly() {
        String output = captureDescribe(TOPIC);

        List<String> drainingLines = output.lines().filter(line -> line.contains("DrainState:")).toList();
        assertEquals(2, drainingLines.size(), output);
        for (String line : drainingLines) {
            assertTrue(line.contains("DrainState: WRITE_GRACE"), line);
            assertTrue(line.contains("DrainWriteFenceMs: 1784124000000 (2026-07-15T14:00:00Z)"), line);
            assertTrue(line.contains("DrainDeadlineMs: 1784127600000 (2026-07-15T15:00:00Z)"), line);
        }
        assertTrue(drainingLines.get(0).contains("Partition: 3"), output);
        assertTrue(drainingLines.get(1).contains("Partition: 4"), output);
    }

    @ParameterizedTest
    @EnumSource(value = PartitionDrainState.class, names = "NOT_DRAINING", mode = EnumSource.Mode.EXCLUDE)
    void testDescribePrintsEveryDrainState(PartitionDrainState state) {
        TopicPartitionInfo partition = new TopicPartitionInfo(0, BROKER, List.of(BROKER), List.of(BROKER),
            List.of(), List.of(), state, WRITE_FENCE_MS, DEADLINE_MS);

        String output = describePartition(partition);

        assertTrue(output.contains("DrainState: " + state.name()), output);
        assertTrue(output.contains("DrainWriteFenceMs: 1784124000000 (2026-07-15T14:00:00Z)"), output);
        assertTrue(output.contains("DrainDeadlineMs: 1784127600000 (2026-07-15T15:00:00Z)"), output);
    }

    @Test
    void testDescribeUnknownStateAndTimes() {
        // What describing by topic ID yields: the partition is known to be draining, the step and times are not.
        TopicPartitionInfo partition = new TopicPartitionInfo(0, BROKER, List.of(BROKER), List.of(BROKER),
            List.of(), List.of(), PartitionDrainState.UNKNOWN, -1L, -1L);

        String output = describePartition(partition);

        assertTrue(output.contains("DrainState: UNKNOWN"), output);
        assertTrue(output.contains("DrainWriteFenceMs: unknown"), output);
        assertTrue(output.contains("DrainDeadlineMs: unknown"), output);
    }

    @Test
    void testDescribeActivePartitionPrintsNoDrainFields() {
        TopicPartitionInfo partition = new TopicPartitionInfo(0, BROKER, List.of(BROKER), List.of(BROKER), List.of(), List.of());

        String output = describePartition(partition);

        assertFalse(output.contains("Drain"), output);
    }

    @Test
    void testDescribeLeaderlessDrainingPartition() {
        TopicPartitionInfo partition = new TopicPartitionInfo(4, null, List.of(BROKER), List.of(),
            List.of(), List.of(), PartitionDrainState.SEALED, WRITE_FENCE_MS, DEADLINE_MS);

        String output = describePartition(partition);

        assertTrue(output.contains("Leader: none"), output);
        assertTrue(output.contains("DrainState: SEALED"), output);
    }

    @Test
    void testFormatDrainTime() {
        assertEquals("unknown", TopicCommand.PartitionDescription.formatDrainTime(OptionalLong.empty()));
        assertEquals("0 (1970-01-01T00:00:00Z)", TopicCommand.PartitionDescription.formatDrainTime(OptionalLong.of(0L)));
        assertEquals("1784124000123 (2026-07-15T14:00:00.123Z)",
            TopicCommand.PartitionDescription.formatDrainTime(OptionalLong.of(1_784_124_000_123L)));
        // A saturated time must still print instead of failing the describe.
        String saturated = TopicCommand.PartitionDescription.formatDrainTime(OptionalLong.of(Long.MAX_VALUE));
        assertTrue(saturated.startsWith(Long.MAX_VALUE + " ("), saturated);
    }

    // ---- helpers

    private void addTopic(String name, int retainedCount, int activeCount) {
        admin.addTopic(false, name, IntStream.range(0, retainedCount)
            .mapToObj(partition -> partition(partition, activeCount))
            .toList(), Map.of(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "1"));
    }

    private static TopicPartitionInfo partition(int partition, int activeCount) {
        return partition < activeCount ?
            new TopicPartitionInfo(partition, BROKER, List.of(BROKER), List.of(BROKER), List.of(), List.of()) :
            new TopicPartitionInfo(partition, BROKER, List.of(BROKER), List.of(BROKER), List.of(), List.of(),
                PartitionDrainState.WRITE_GRACE, WRITE_FENCE_MS, DEADLINE_MS);
    }

    private void acceptCreatePartitions() {
        failCreatePartitions(Map.of());
    }

    /**
     * Answer a request with a future per requested topic: failed for the given topics, successful otherwise.
     */
    private void failCreatePartitions(Map<String, Exception> failures) {
        doAnswer(invocation -> {
            Map<String, NewPartitions> request = invocation.getArgument(0);
            Map<String, KafkaFuture<Void>> futures = new HashMap<>();
            request.keySet().forEach(topic -> {
                KafkaFutureImpl<Void> future = new KafkaFutureImpl<>();
                if (failures.containsKey(topic)) {
                    future.completeExceptionally(failures.get(topic));
                } else {
                    future.complete(null);
                }
                futures.put(topic, future);
            });
            CreatePartitionsResult result = mock(CreatePartitionsResult.class);
            when(result.values()).thenReturn(futures);
            return result;
        }).when(admin).createPartitions(anyMap(), any());
    }

    @SuppressWarnings("unchecked")
    private Map<String, NewPartitions> capturedCreatePartitions() {
        ArgumentCaptor<Map<String, NewPartitions>> request = ArgumentCaptor.forClass(Map.class);
        verify(admin).createPartitions(request.capture(), any());
        return request.getValue();
    }

    private void verifyNoMutation() {
        verify(admin, never()).createPartitions(anyMap(), any());
        verify(admin, never()).deletePartitions(anyMap(), any());
    }

    private String captureOutput(String... args) {
        return ToolsTestUtils.captureStandardOut(() -> {
            try {
                service.alterTopic(options(args));
            } catch (ExecutionException | InterruptedException e) {
                throw new RuntimeException(e);
            }
        });
    }

    private String captureDescribe(String topic) {
        return ToolsTestUtils.captureStandardOut(() -> {
            try {
                service.describeTopic(new TopicCommand.TopicCommandOptions(new String[] {
                    "--bootstrap-server", "localhost:9092", "--describe", "--topic", topic}));
            } catch (ExecutionException | InterruptedException e) {
                throw new RuntimeException(e);
            }
        });
    }

    private static String describePartition(TopicPartitionInfo partition) {
        TopicCommand.PartitionDescription description =
            new TopicCommand.PartitionDescription(TOPIC, partition, new Config(List.of()), null);
        return ToolsTestUtils.captureStandardOut(description::printDescription);
    }

    /**
     * Options for {@code --alter}. The first argument is the topic unless it is an option, in which case the
     * default topic is used.
     */
    private static TopicCommand.TopicCommandOptions options(String... args) {
        List<String> options = new ArrayList<>(List.of("--bootstrap-server", "localhost:9092", "--alter"));
        List<String> rest = new ArrayList<>(List.of(args));
        options.add("--topic");
        options.add(rest.get(0).startsWith("--") ? TOPIC : rest.remove(0));
        options.addAll(rest);
        return new TopicCommand.TopicCommandOptions(options.toArray(new String[0]));
    }
}
