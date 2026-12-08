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

import org.apache.kafka.clients.admin.DeletePartitionsOptions;
import org.apache.kafka.clients.admin.DeletePartitionsResult;
import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.clients.admin.PartitionsToDelete;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionDrainState;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.ThrottlingQuotaExceededException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.TopicDeletionDisabledException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.common.utils.internals.Exit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import joptsimple.OptionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Deleting partitions with {@code kafka-topics.sh --alter --decrease-partitions-to}.
 */
class TopicCommandDecreasePartitionsTest {
    private static final Node BROKER = new Node(0, "localhost", 9092);

    private MockAdminClient admin;
    private TopicCommand.TopicService service;

    @BeforeEach
    void setup() {
        admin = spy(new MockAdminClient(List.of(BROKER), BROKER));
        service = new TopicCommand.TopicService(admin);
    }

    @AfterEach
    void tearDown() {
        admin.close();
        Exit.resetExitProcedure();
    }

    // ---- what is sent

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 9})
    void testSendsTheTargetAsGiven(int target) throws Exception {
        addTopic("orders", 10, 10);
        acceptDeletion();

        service.alterTopic(options("orders", "--decrease-partitions-to", Integer.toString(target)));

        Map<String, PartitionsToDelete> request = capturedRequest();
        assertEquals(List.of("orders"), List.copyOf(request.keySet()));
        assertEquals(target, request.get("orders").totalCount());
        assertFalse(request.get("orders").allowCompacted());
        verify(admin, never()).createPartitions(anyMap(), any());
    }

    @Test
    void testDoesNotDescribeTopicsToComputeTheTarget() throws Exception {
        addTopic("orders", 10, 10);
        acceptDeletion();

        service.alterTopic(options("orders", "--decrease-partitions-to", "7"));

        // The target is absolute. A partition count that the tool read could be stale by the time the request arrives.
        verify(admin, never()).describeTopics(anyCollection());
        verify(admin, never()).describeTopics(anyCollection(), any());
    }

    @Test
    void testTargetIsNotAdjustedForADrainInProgress() throws Exception {
        addTopic("orders", 10, 7);
        acceptDeletion();

        service.alterTopic(options("orders", "--decrease-partitions-to", "5"));

        assertEquals(5, capturedRequest().get("orders").totalCount());
    }

    @Test
    void testRepeatingTheTargetOfADrainInProgressIsSentToTheController() throws Exception {
        addTopic("orders", 10, 7);
        acceptDeletion();

        String output = captureOutput("orders", "--decrease-partitions-to", "7");

        // The controller answers the request as a success without any change; the tool does not second-guess it.
        assertEquals(7, capturedRequest().get("orders").totalCount());
        assertTrue(output.contains("Initiated partition deletion for topic 'orders' to target count 7."), output);
    }

    @Test
    void testOptionsDisableQuotaRetryAndValidationByDefault() throws Exception {
        addTopic("orders", 10, 10);
        acceptDeletion();

        service.alterTopic(options("orders", "--decrease-partitions-to", "7"));

        DeletePartitionsOptions options = capturedOptions();
        assertFalse(options.validateOnly());
        assertFalse(options.shouldRetryOnQuotaViolation());
    }

    @Test
    void testValidateOnlyIsSent() throws Exception {
        addTopic("orders", 10, 10);
        acceptDeletion();

        service.alterTopic(options("orders", "--decrease-partitions-to", "7", "--validate-only"));

        DeletePartitionsOptions options = capturedOptions();
        assertTrue(options.validateOnly());
        assertFalse(options.shouldRetryOnQuotaViolation());
        assertEquals(7, capturedRequest().get("orders").totalCount());
    }

    @Test
    void testAllowCompactedIsSent() throws Exception {
        addTopic("profiles", 6, 6);
        acceptDeletion();

        service.alterTopic(options("profiles", "--decrease-partitions-to", "3", "--allow-compacted"));

        PartitionsToDelete target = capturedRequest().get("profiles");
        assertEquals(3, target.totalCount());
        assertTrue(target.allowCompacted());
        assertFalse(capturedOptions().validateOnly());
    }

    @Test
    void testAllowCompactedAndValidateOnlyTogether() throws Exception {
        addTopic("profiles", 6, 6);
        acceptDeletion();

        service.alterTopic(options("profiles", "--decrease-partitions-to", "3", "--allow-compacted", "--validate-only"));

        assertTrue(capturedRequest().get("profiles").allowCompacted());
        assertTrue(capturedOptions().validateOnly());
    }

    @Test
    void testToolDoesNotReadTopicConfigsForCompactedTopics() throws Exception {
        admin.addTopic(false, "profiles", partitions(6, 6), Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, "compact"));
        acceptDeletion();

        service.alterTopic(options("profiles", "--decrease-partitions-to", "3"));

        // The controller decides whether --allow-compacted was required.
        assertFalse(capturedRequest().get("profiles").allowCompacted());
        verify(admin, never()).describeConfigs(anyCollection());
        verify(admin, never()).describeConfigs(anyCollection(), any());
    }

    @Test
    void testTopicPatternAppliesTheSameTargetToEveryMatchedTopic() throws Exception {
        addTopic("orders-eu", 10, 10);
        addTopic("orders-us", 8, 8);
        addTopic("payments", 8, 8);
        acceptDeletion();

        service.alterTopic(options("orders-.*", "--decrease-partitions-to", "4", "--allow-compacted"));

        Map<String, PartitionsToDelete> request = capturedRequest();
        assertEquals(List.of("orders-eu", "orders-us"), request.keySet().stream().sorted().toList());
        request.values().forEach(target -> {
            assertEquals(4, target.totalCount());
            assertTrue(target.allowCompacted());
        });
    }

    @Test
    void testOneRequestForAllMatchedTopics() throws Exception {
        addTopic("orders-eu", 10, 10);
        addTopic("orders-us", 8, 8);
        acceptDeletion();

        service.alterTopic(options("orders-.*", "--decrease-partitions-to", "4"));

        verify(admin).deletePartitions(anyMap(), any());
    }

    // ---- what the tool rejects itself

    @ParameterizedTest
    @ValueSource(ints = {0, -1, -100})
    void testNonPositiveTargetIsRejectedByTheTool(int target) {
        addTopic("orders", 10, 10);

        IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
            () -> service.alterTopic(options("orders", "--decrease-partitions-to", Integer.toString(target))));

        assertEquals("--decrease-partitions-to must be a positive integer", exception.getMessage());
        verifyNoMutation();
    }

    @Test
    void testTargetAtOrAboveTheCountIsLeftToTheController() throws Exception {
        addTopic("orders", 10, 10);
        failDeletion(Map.of("orders", new InvalidPartitionsException(
            "Topic 'orders' has 10 active partitions; a target of 10 would not be a decrease.")));

        ExecutionException exception = assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("orders", "--decrease-partitions-to", "10")));

        assertInstanceOf(InvalidPartitionsException.class, exception.getCause());
        assertEquals("Topic 'orders' has 10 active partitions; a target of 10 would not be a decrease.",
            exception.getCause().getMessage());
        assertEquals(10, capturedRequest().get("orders").totalCount());
    }

    @Test
    void testMissingTopicFailsBeforeAnyRequest() {
        addTopic("orders", 10, 10);

        assertThrows(IllegalArgumentException.class,
            () -> service.alterTopic(options("no-such-topic", "--decrease-partitions-to", "3")));

        verifyNoMutation();
    }

    @Test
    void testMissingTopicWithIfExistsIsANoOp() throws Exception {
        addTopic("orders", 10, 10);

        service.alterTopic(options("no-such-topic", "--decrease-partitions-to", "3", "--if-exists"));

        verifyNoMutation();
    }

    // ---- argument checks

    @Test
    void testDecreasePartitionsToRequiresAlter() {
        assertUsageError("--create", "--topic", "orders", "--decrease-partitions-to", "3");
        assertUsageError("--describe", "--topic", "orders", "--decrease-partitions-to", "3");
        assertUsageError("--delete", "--topic", "orders", "--decrease-partitions-to", "3");
        assertUsageError("--list", "--decrease-partitions-to", "3");
    }

    @Test
    void testDecreasePartitionsToIsMutuallyExclusiveWithPartitions() {
        assertUsageError("--alter", "--topic", "orders", "--decrease-partitions-to", "3", "--partitions", "5");
    }

    @Test
    void testDecreasePartitionsToIsMutuallyExclusiveWithReplicaAssignment() {
        assertUsageError("--alter", "--topic", "orders", "--decrease-partitions-to", "2", "--replica-assignment", "0,0");
    }

    @Test
    void testAlterRequiresATarget() {
        assertUsageError("--alter", "--topic", "orders");
    }

    @ParameterizedTest
    @ValueSource(strings = {"--validate-only", "--allow-compacted"})
    void testDeletionFlagsRequireDecreasePartitionsTo(String flag) {
        assertUsageError("--alter", "--topic", "orders", "--partitions", "5", flag);
        assertUsageError("--alter", "--topic", "orders", flag);
    }

    @ParameterizedTest
    @MethodSource("flagsAndOtherActions")
    void testDeletionFlagsAreRejectedWithOtherActions(String flag, List<String> action) {
        List<String> args = new ArrayList<>(action);
        args.add(flag);
        assertUsageError(args.toArray(new String[0]));
    }

    static Stream<Arguments> flagsAndOtherActions() {
        List<List<String>> actions = List.of(
            List.of("--create", "--topic", "orders", "--partitions", "3", "--replication-factor", "1"),
            List.of("--describe", "--topic", "orders"),
            List.of("--delete", "--topic", "orders"),
            List.of("--list"));
        return Stream.of("--validate-only", "--allow-compacted")
            .flatMap(flag -> actions.stream().map(action -> Arguments.of(flag, action)));
    }

    @Test
    void testRemovedOptionsAreNoLongerAccepted() {
        assertThrows(OptionException.class, () -> parse("--alter", "--topic", "orders", "--delete-partitions", "2"));
        assertThrows(OptionException.class,
            () -> parse("--alter", "--topic", "orders", "--decrease-partitions-to", "2", "--force"));
    }

    @Test
    void testDecreasePartitionsToNeedsAnInteger() {
        assertThrows(OptionException.class, () -> parse("--alter", "--topic", "orders", "--decrease-partitions-to"));
        TopicCommand.TopicCommandOptions options = parse("--alter", "--topic", "orders", "--decrease-partitions-to", "many");
        assertThrows(OptionException.class, options::decreasePartitionsTo);
    }

    @Test
    void testValidOptionCombinationsParse() {
        TopicCommand.TopicCommandOptions plain = parse("--alter", "--topic", "orders", "--decrease-partitions-to", "3");
        assertEquals(3, plain.decreasePartitionsTo().orElseThrow());
        assertFalse(plain.validateOnly());
        assertFalse(plain.allowCompacted());
        assertTrue(plain.partitions().isEmpty());

        TopicCommand.TopicCommandOptions all = parse("--alter", "--topic", "orders", "--decrease-partitions-to", "3",
            "--validate-only", "--allow-compacted", "--if-exists");
        assertTrue(all.validateOnly());
        assertTrue(all.allowCompacted());

        TopicCommand.TopicCommandOptions increase = parse("--alter", "--topic", "orders", "--partitions", "9");
        assertTrue(increase.decreasePartitionsTo().isEmpty());
        assertFalse(increase.validateOnly());
        assertFalse(increase.allowCompacted());
    }

    // ---- what the tool prints

    @Test
    void testAcceptedDeletionIsReportedAsAsynchronous() {
        addTopic("orders", 10, 10);
        acceptDeletion();

        String output = captureOutput("orders", "--decrease-partitions-to", "7");

        assertEquals("Initiated partition deletion for topic 'orders' to target count 7. Removal is asynchronous.",
            output.trim());
    }

    @Test
    void testValidationIsReportedAsNoChange() {
        addTopic("orders", 10, 10);
        acceptDeletion();

        String output = captureOutput("orders", "--decrease-partitions-to", "7", "--validate-only");

        assertEquals("Validated partition deletion for topic 'orders' to target count 7. No change was made.",
            output.trim());
        assertFalse(output.contains("Initiated"), output);
    }

    @Test
    void testEveryAcceptedTopicIsReported() {
        addTopic("orders-eu", 10, 10);
        addTopic("orders-us", 8, 8);
        acceptDeletion();

        String output = captureOutput("orders-.*", "--decrease-partitions-to", "4");

        assertTrue(output.contains("Initiated partition deletion for topic 'orders-eu' to target count 4."), output);
        assertTrue(output.contains("Initiated partition deletion for topic 'orders-us' to target count 4."), output);
        assertEquals(2, output.lines().count(), output);
    }

    @Test
    void testFailedDeletionIsNotReportedAsAccepted() {
        addTopic("orders", 10, 10);
        failDeletion(Map.of("orders", new InvalidPartitionsException("rejected")));

        AtomicReference<Throwable> failure = new AtomicReference<>();
        String output = ToolsTestUtils.captureStandardOut(() -> failure.set(assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("orders", "--decrease-partitions-to", "7")))));

        assertFalse(output.contains("Initiated partition deletion"), output);
        assertFalse(output.contains("Validated partition deletion"), output);
        assertInstanceOf(InvalidPartitionsException.class, failure.get().getCause());
    }

    @Test
    void testAcceptedTopicsAreReportedWhenAnotherTopicFails() {
        addTopic("orders-eu", 10, 10);
        addTopic("orders-us", 3, 3);
        failDeletion(Map.of("orders-us", new InvalidPartitionsException(
            "Topic 'orders-us' has 3 active partitions; a target of 4 would not be a decrease.")));

        AtomicReference<Throwable> failure = new AtomicReference<>();
        String output = ToolsTestUtils.captureStandardOut(() -> failure.set(assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("orders-.*", "--decrease-partitions-to", "4")))));

        // The controller decides each topic separately: the operation is not atomic across topics.
        assertTrue(output.contains("Initiated partition deletion for topic 'orders-eu' to target count 4."), output);
        assertFalse(output.contains("'orders-us' to target count"), output);
        assertInstanceOf(InvalidPartitionsException.class, failure.get().getCause());
        assertTrue(failure.get().getCause().getMessage().contains("orders-us"));
    }

    @Test
    void testSeveralFailedTopicsAreAllReported() {
        addTopic("orders-eu", 3, 3);
        addTopic("orders-us", 3, 3);
        addTopic("orders-ap", 9, 9);
        failDeletion(Map.of(
            "orders-eu", new InvalidPartitionsException("eu is too small"),
            "orders-us", new TopicAuthorizationException("us is not authorized")));

        AtomicReference<Throwable> failure = new AtomicReference<>();
        String output = ToolsTestUtils.captureStandardOut(() -> failure.set(assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("orders-.*", "--decrease-partitions-to", "4")))));

        assertTrue(output.contains("Initiated partition deletion for topic 'orders-ap'"), output);
        String message = failure.get().getCause().getMessage();
        assertTrue(message.contains("2 topics failed"), message);
        assertTrue(message.contains("eu is too small"), message);
        assertTrue(message.contains("us is not authorized"), message);
        assertEquals(2, failure.get().getSuppressed().length);
    }

    // ---- errors from the controller

    @Test
    void testCompactedTopicErrorNamesTheCommandLineOption() {
        addTopic("profiles", 6, 6);
        failDeletion(Map.of("profiles", new InvalidRequestException("Topic 'profiles' has cleanup.policy=compact. " +
            "Deleting partitions permanently removes the latest value of the keys stored in them. " +
            "Set AllowCompacted to delete them anyway.")));

        ExecutionException exception = assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("profiles", "--decrease-partitions-to", "3")));

        assertInstanceOf(InvalidRequestException.class, exception.getCause());
        assertEquals("Topic 'profiles' has cleanup.policy=compact. Deleting partitions permanently removes the " +
            "latest value of the keys stored in them. Use --allow-compacted to delete them anyway.",
            exception.getCause().getMessage());
    }

    @Test
    void testOtherInvalidRequestErrorsAreNotRewritten() {
        addTopic("orders", 6, 6);
        InvalidRequestException error = new InvalidRequestException("Duplicate topic name.");
        failDeletion(Map.of("orders", error));

        ExecutionException exception = assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("orders", "--decrease-partitions-to", "3")));

        assertSame(error, exception.getCause());
    }

    @ParameterizedTest
    @MethodSource("controllerErrors")
    void testControllerErrorsAreReportedUnchanged(Exception error) {
        addTopic("orders", 6, 6);
        failDeletion(Map.of("orders", error));

        ExecutionException exception = assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("orders", "--decrease-partitions-to", "3")));

        assertSame(error, exception.getCause());
    }

    static Stream<Exception> controllerErrors() {
        return Stream.of(
            new InvalidPartitionsException("The requested partition count is not valid."),
            new InvalidTopicException("Cannot delete partitions of the internal topic '__consumer_offsets'."),
            new TopicAuthorizationException("not authorized"),
            new TopicDeletionDisabledException("Topic deletion is disabled."),
            new UnsupportedVersionException("The cluster does not support partition deletion."),
            new ThrottlingQuotaExceededException(1000, "The mutation quota is exhausted."),
            new org.apache.kafka.common.errors.TimeoutException("timed out"));
    }

    @Test
    void testQuotaViolationIsNotRetried() {
        addTopic("orders", 6, 6);
        failDeletion(Map.of("orders", new ThrottlingQuotaExceededException(1000, "quota")));

        assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("orders", "--decrease-partitions-to", "3")));

        assertFalse(capturedOptions().shouldRetryOnQuotaViolation());
        verify(admin).deletePartitions(anyMap(), any());
    }

    @Test
    void testValidationFailureIsReportedLikeARealFailure() {
        addTopic("orders", 6, 6);
        failDeletion(Map.of("orders", new TopicDeletionDisabledException("Topic deletion is disabled.")));

        AtomicReference<Throwable> failure = new AtomicReference<>();
        String output = ToolsTestUtils.captureStandardOut(() -> failure.set(assertThrows(ExecutionException.class,
            () -> service.alterTopic(options("orders", "--decrease-partitions-to", "3", "--validate-only")))));

        assertInstanceOf(TopicDeletionDisabledException.class, failure.get().getCause());
        assertFalse(output.contains("Validated"), output);
        assertTrue(capturedOptions().validateOnly());
    }

    // ---- helpers

    private void addTopic(String name, int retainedCount, int activeCount) {
        admin.addTopic(false, name, partitions(retainedCount, activeCount), Map.of());
    }

    private static List<TopicPartitionInfo> partitions(int retainedCount, int activeCount) {
        return IntStream.range(0, retainedCount)
            .mapToObj(partition -> partition < activeCount ?
                new TopicPartitionInfo(partition, BROKER, List.of(BROKER), List.of(BROKER), List.of(), List.of()) :
                new TopicPartitionInfo(partition, BROKER, List.of(BROKER), List.of(BROKER), List.of(), List.of(),
                    PartitionDrainState.WRITES_FENCED, 1_000L, 2_000L))
            .toList();
    }

    private void acceptDeletion() {
        failDeletion(Map.of());
    }

    /**
     * Answer a deletion request with a future per requested topic: failed for the given topics, successful otherwise.
     */
    private void failDeletion(Map<String, Exception> failures) {
        doAnswer(invocation -> {
            Map<String, PartitionsToDelete> request = invocation.getArgument(0);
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
            DeletePartitionsResult result = mock(DeletePartitionsResult.class);
            when(result.values()).thenReturn(futures);
            return result;
        }).when(admin).deletePartitions(anyMap(), any());
    }

    @SuppressWarnings("unchecked")
    private Map<String, PartitionsToDelete> capturedRequest() {
        ArgumentCaptor<Map<String, PartitionsToDelete>> request = ArgumentCaptor.forClass(Map.class);
        verify(admin).deletePartitions(request.capture(), any());
        return request.getValue();
    }

    private DeletePartitionsOptions capturedOptions() {
        ArgumentCaptor<DeletePartitionsOptions> options = ArgumentCaptor.forClass(DeletePartitionsOptions.class);
        verify(admin).deletePartitions(anyMap(), options.capture());
        return options.getValue();
    }

    private void verifyNoMutation() {
        verify(admin, never()).deletePartitions(anyMap(), any());
        verify(admin, never()).createPartitions(anyMap(), any());
    }

    private String captureOutput(String topic, String... args) {
        return ToolsTestUtils.captureStandardOut(() -> {
            try {
                service.alterTopic(options(topic, args));
            } catch (ExecutionException | InterruptedException e) {
                throw new RuntimeException(e);
            }
        });
    }

    private static TopicCommand.TopicCommandOptions options(String topic, String... args) {
        List<String> options = new ArrayList<>(List.of("--bootstrap-server", "localhost:9092", "--alter", "--topic", topic));
        options.addAll(List.of(args));
        return new TopicCommand.TopicCommandOptions(options.toArray(new String[0]));
    }

    private static TopicCommand.TopicCommandOptions parse(String... args) {
        List<String> options = new ArrayList<>(List.of("--bootstrap-server", "localhost:9092"));
        options.addAll(List.of(args));
        return new TopicCommand.TopicCommandOptions(options.toArray(new String[0]));
    }

    /**
     * The command line is rejected with a usage message before anything is sent.
     */
    private static void assertUsageError(String... args) {
        Exit.setExitProcedure((exitCode, message) -> {
            throw new IllegalStateException("exit " + exitCode);
        });
        try {
            IllegalStateException exit = assertThrows(IllegalStateException.class, () -> parse(args),
                () -> "Expected a usage error for " + String.join(" ", args));
            assertEquals("exit 1", exit.getMessage());
        } finally {
            Exit.resetExitProcedure();
        }
    }
}
