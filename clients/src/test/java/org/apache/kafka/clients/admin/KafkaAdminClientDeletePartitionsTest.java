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
package org.apache.kafka.clients.admin;

import org.apache.kafka.clients.MockClient;
import org.apache.kafka.clients.NodeApiVersions;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.errors.ClusterAuthorizationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.PolicyViolationException;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.ThrottlingQuotaExceededException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.TopicDeletionDisabledException;
import org.apache.kafka.common.errors.UnknownServerException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.errors.UnsupportedEndpointTypeException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.message.ApiVersionsResponseData.ApiVersion;
import org.apache.kafka.common.message.DeletePartitionsRequestData;
import org.apache.kafka.common.message.DeletePartitionsRequestData.DeletePartitionsTopic;
import org.apache.kafka.common.message.DeletePartitionsResponseData;
import org.apache.kafka.common.message.DeletePartitionsResponseData.DeletePartitionsTopicResult;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.ApiVersionsResponse;
import org.apache.kafka.common.requests.DeletePartitionsRequest;
import org.apache.kafka.common.requests.DeletePartitionsResponse;
import org.apache.kafka.common.requests.RequestTestUtils;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests of {@link KafkaAdminClient#deletePartitions(Map, DeletePartitionsOptions)}.
 */
public class KafkaAdminClientDeletePartitionsTest extends KafkaAdminClientTestBase {

    @Test
    public void testDeletePartitionsSendsTheCountToKeepWithDefaultFlags() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            List<DeletePartitionsRequestData> requests = new ArrayList<>();
            env.kafkaClient().prepareResponse(capture(requests),
                response(0, result("my_topic", Errors.NONE), result("other_topic", Errors.NONE)));

            Map<String, PartitionsToDelete> counts = new HashMap<>();
            counts.put("my_topic", PartitionsToDelete.decreaseTo(7));
            counts.put("other_topic", PartitionsToDelete.decreaseTo(1));
            DeletePartitionsResult result = env.adminClient().deletePartitions(counts);

            assertNull(result.all().get(10, TimeUnit.SECONDS));
            assertEquals(counts.keySet(), result.values().keySet());
            assertEquals(1, requests.size());
            DeletePartitionsRequestData request = requests.get(0);
            assertEquals(2, request.topics().size());
            assertEquals(7, request.topics().find("my_topic").count());
            assertEquals(1, request.topics().find("other_topic").count());
            assertFalse(request.topics().find("my_topic").allowCompacted());
            assertFalse(request.topics().find("other_topic").allowCompacted());
            assertFalse(request.validateOnly());
            assertTrue(request.timeoutMs() > 0, "The request must carry the time left for controller acceptance");
        }
    }

    @Test
    public void testDeletePartitionsReportsEachTopicSeparately() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(response(0,
                result("my_topic", Errors.NONE),
                result("other_topic", Errors.INVALID_PARTITIONS, "count must be less than current")));

            Map<String, PartitionsToDelete> counts = new HashMap<>();
            counts.put("my_topic", PartitionsToDelete.decreaseTo(2));
            counts.put("other_topic", PartitionsToDelete.decreaseTo(5));
            DeletePartitionsResult results = env.adminClient().deletePartitions(counts);

            assertNull(results.values().get("my_topic").get(10, TimeUnit.SECONDS));
            KafkaFuture<Void> otherTopicResult = results.values().get("other_topic");
            assertEquals("count must be less than current",
                assertInstanceOf(InvalidPartitionsException.class,
                    assertThrows(ExecutionException.class, otherTopicResult::get).getCause()).getMessage());
            // One failed topic fails the combined future, although the other topic was accepted.
            TestUtils.assertFutureThrows(InvalidPartitionsException.class, results.all());
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    public void testDeletePartitionsForwardsValidateOnlyAndAllowCompacted(boolean validateOnly,
                                                                         boolean allowCompacted) throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            List<DeletePartitionsRequestData> requests = new ArrayList<>();
            env.kafkaClient().prepareResponse(capture(requests),
                response(0, result("my_topic", Errors.NONE), result("other_topic", Errors.NONE)));
            DeletePartitionsOptions options = new DeletePartitionsOptions().validateOnly(validateOnly);

            env.adminClient().deletePartitions(Map.of(
                "my_topic", PartitionsToDelete.decreaseTo(2).allowCompacted(allowCompacted),
                "other_topic", PartitionsToDelete.decreaseTo(3).allowCompacted(allowCompacted)), options)
                .all().get(10, TimeUnit.SECONDS);

            DeletePartitionsRequestData request = requests.get(0);
            assertEquals(validateOnly, request.validateOnly());
            assertEquals(2, request.topics().size());
            assertEquals(2, request.topics().find("my_topic").count());
            assertEquals(3, request.topics().find("other_topic").count());
            request.topics().forEach(topic -> assertEquals(allowCompacted, topic.allowCompacted()));
        }
    }

    @Test
    public void testAllowCompactedIsSentPerTopic() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            List<DeletePartitionsRequestData> requests = new ArrayList<>();
            env.kafkaClient().prepareResponse(capture(requests), response(0,
                result("compacted", Errors.NONE), result("plain", Errors.NONE), result("explicit", Errors.NONE)));

            env.adminClient().deletePartitions(Map.of(
                "compacted", PartitionsToDelete.decreaseTo(1).allowCompacted(true),
                "plain", PartitionsToDelete.decreaseTo(1),
                "explicit", PartitionsToDelete.decreaseTo(1).allowCompacted(false))).all().get(10, TimeUnit.SECONDS);

            DeletePartitionsRequestData request = requests.get(0);
            assertTrue(request.topics().find("compacted").allowCompacted());
            assertFalse(request.topics().find("plain").allowCompacted());
            assertFalse(request.topics().find("explicit").allowCompacted());
        }
    }

    @Test
    public void testCompactedTopicWithoutAllowCompactedFailsWithInvalidRequest() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(request ->
                    !((DeletePartitionsRequest) request).data().topics().find("compacted").allowCompacted(),
                response(0, result("compacted", Errors.INVALID_REQUEST, "The cleanup.policy of the topic contains compact")));
            env.kafkaClient().prepareResponse(request ->
                    ((DeletePartitionsRequest) request).data().topics().find("compacted").allowCompacted(),
                response(0, result("compacted", Errors.NONE)));

            InvalidRequestException failure = TestUtils.assertFutureThrows(InvalidRequestException.class,
                env.adminClient().deletePartitions(Map.of("compacted", PartitionsToDelete.decreaseTo(1))).all());
            assertEquals("The cleanup.policy of the topic contains compact", failure.getMessage());

            assertNull(env.adminClient().deletePartitions(
                Map.of("compacted", PartitionsToDelete.decreaseTo(1).allowCompacted(true))).all().get(10, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testValidateOnlySucceedsWithoutASecondRequest() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            List<DeletePartitionsRequestData> requests = new ArrayList<>();
            env.kafkaClient().prepareResponse(capture(requests), response(0, result("orders", Errors.NONE)));

            // The example of the KIP: validate the reduction of a ten-partition topic to seven.
            Map<String, PartitionsToDelete> request = Map.of("orders", PartitionsToDelete.decreaseTo(7));
            assertNull(env.adminClient().deletePartitions(request, new DeletePartitionsOptions().validateOnly(true))
                .all().get(10, TimeUnit.SECONDS));

            assertEquals(1, requests.size());
            assertTrue(requests.get(0).validateOnly());
            assertEquals(7, requests.get(0).topics().find("orders").count());
            assertEquals(0, env.kafkaClient().inFlightRequestCount());

            env.kafkaClient().prepareResponse(capture(requests), response(0, result("orders", Errors.NONE)));
            assertNull(env.adminClient().deletePartitions(request).all().get(10, TimeUnit.SECONDS));
            assertFalse(requests.get(1).validateOnly());
            assertEquals(7, requests.get(1).topics().find("orders").count());
        }
    }

    @Test
    public void testRepeatedRequestIsSentAgainUnchanged() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            List<DeletePartitionsRequestData> requests = new ArrayList<>();
            env.kafkaClient().prepareResponse(capture(requests), response(0, result("orders", Errors.NONE)));
            env.kafkaClient().prepareResponse(capture(requests), response(0, result("orders", Errors.NONE)));
            Map<String, PartitionsToDelete> request = Map.of("orders", PartitionsToDelete.decreaseTo(7));

            // The controller answers a repeated request for the target of the drain in progress with
            // success, so the client must not treat the second call differently from the first.
            assertNull(env.adminClient().deletePartitions(request).all().get(10, TimeUnit.SECONDS));
            assertNull(env.adminClient().deletePartitions(request).all().get(10, TimeUnit.SECONDS));

            assertEquals(2, requests.size());
            assertEquals(requests.get(0).topics(), requests.get(1).topics());
            assertEquals(requests.get(0).validateOnly(), requests.get(1).validateOnly());
        }
    }

    @Test
    public void testDeletePartitionsIsSentToTheController() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            Node controller = env.cluster().controller();
            // A response prepared for the controller is only consumed by a request to that node.
            env.kafkaClient().prepareResponseFrom(request -> request instanceof DeletePartitionsRequest,
                response(0, result("orders", Errors.NONE)), controller);

            assertNull(env.adminClient().deletePartitions(Map.of("orders", PartitionsToDelete.decreaseTo(3)))
                .all().get(10, TimeUnit.SECONDS));
            assertEquals(0, env.kafkaClient().numAwaitingResponses());
        }
    }

    private static Stream<Arguments> topicErrors() {
        return Stream.of(
            Arguments.of(Errors.UNKNOWN_TOPIC_OR_PARTITION, UnknownTopicOrPartitionException.class),
            Arguments.of(Errors.INVALID_TOPIC_EXCEPTION, InvalidTopicException.class),
            Arguments.of(Errors.TOPIC_AUTHORIZATION_FAILED, TopicAuthorizationException.class),
            Arguments.of(Errors.CLUSTER_AUTHORIZATION_FAILED, ClusterAuthorizationException.class),
            Arguments.of(Errors.UNSUPPORTED_VERSION, UnsupportedVersionException.class),
            Arguments.of(Errors.INVALID_PARTITIONS, InvalidPartitionsException.class),
            Arguments.of(Errors.INVALID_REQUEST, InvalidRequestException.class),
            Arguments.of(Errors.TOPIC_DELETION_DISABLED, TopicDeletionDisabledException.class),
            Arguments.of(Errors.REQUEST_TIMED_OUT, TimeoutException.class),
            Arguments.of(Errors.POLICY_VIOLATION, PolicyViolationException.class),
            Arguments.of(Errors.UNKNOWN_SERVER_ERROR, UnknownServerException.class));
    }

    @ParameterizedTest
    @MethodSource("topicErrors")
    public void testTopicErrorIsMappedToItsException(Errors error, Class<? extends Throwable> expected) throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(response(0,
                result("failed", error, "reason from the controller"), result("accepted", Errors.NONE)));

            DeletePartitionsResult result = env.adminClient().deletePartitions(Map.of(
                "failed", PartitionsToDelete.decreaseTo(2), "accepted", PartitionsToDelete.decreaseTo(2)));

            Throwable failure = TestUtils.assertFutureThrows(expected, result.values().get("failed"));
            assertEquals("reason from the controller", failure.getMessage());
            assertNull(result.values().get("accepted").get(10, TimeUnit.SECONDS));
            // A failed topic is not sent again.
            assertEquals(0, env.kafkaClient().inFlightRequestCount());
        }
    }

    @ParameterizedTest
    @MethodSource("topicErrors")
    public void testTopicErrorWithoutMessageUsesTheDefaultMessage(Errors error, Class<? extends Throwable> expected) {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(response(0, result("failed", error)));

            Throwable failure = TestUtils.assertFutureThrows(expected,
                env.adminClient().deletePartitions(Map.of("failed", PartitionsToDelete.decreaseTo(2))).all());
            assertEquals(error.message(), failure.getMessage());
        }
    }

    @ParameterizedTest
    @ValueSource(shorts = {146, 147})
    public void testFormerPartitionDeletionErrorCodesAreUnknownErrors(short errorCode) {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(new DeletePartitionsResponse(new DeletePartitionsResponseData()
                .setResults(List.of(new DeletePartitionsTopicResult().setName("orders").setErrorCode(errorCode)))));

            // The design has no error code of its own; these two values are not assigned to any error.
            TestUtils.assertFutureThrows(UnknownServerException.class,
                env.adminClient().deletePartitions(Map.of("orders", PartitionsToDelete.decreaseTo(2))).all());
        }
    }

    @Test
    public void testEveryTopicCanFailWithADifferentError() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(response(0,
                result("accepted", Errors.NONE),
                result("unknown", Errors.UNKNOWN_TOPIC_OR_PARTITION),
                result("__consumer_offsets", Errors.INVALID_TOPIC_EXCEPTION),
                result("denied", Errors.TOPIC_AUTHORIZATION_FAILED),
                result("too-many", Errors.INVALID_PARTITIONS),
                result("compacted", Errors.INVALID_REQUEST),
                result("disabled", Errors.TOPIC_DELETION_DISABLED)));
            Map<String, PartitionsToDelete> request = new HashMap<>();
            for (String topic : List.of("accepted", "unknown", "__consumer_offsets", "denied", "too-many", "compacted", "disabled"))
                request.put(topic, PartitionsToDelete.decreaseTo(1));

            DeletePartitionsResult result = env.adminClient().deletePartitions(request);

            assertNull(result.values().get("accepted").get(10, TimeUnit.SECONDS));
            TestUtils.assertFutureThrows(UnknownTopicOrPartitionException.class, result.values().get("unknown"));
            TestUtils.assertFutureThrows(InvalidTopicException.class, result.values().get("__consumer_offsets"));
            TestUtils.assertFutureThrows(TopicAuthorizationException.class, result.values().get("denied"));
            TestUtils.assertFutureThrows(InvalidPartitionsException.class, result.values().get("too-many"));
            TestUtils.assertFutureThrows(InvalidRequestException.class, result.values().get("compacted"));
            TestUtils.assertFutureThrows(TopicDeletionDisabledException.class, result.values().get("disabled"));
            assertTrue(result.all().isCompletedExceptionally());
        }
    }

    @Test
    public void testTopicMissingFromTheResponseFailsOnlyThatTopic() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(response(0, result("answered", Errors.NONE)));

            DeletePartitionsResult result = env.adminClient().deletePartitions(Map.of(
                "answered", PartitionsToDelete.decreaseTo(2), "missing", PartitionsToDelete.decreaseTo(2)));

            assertNull(result.values().get("answered").get(10, TimeUnit.SECONDS));
            ApiException failure = TestUtils.assertFutureThrows(ApiException.class, result.values().get("missing"));
            assertEquals("The controller response did not contain a result for topic missing", failure.getMessage());
        }
    }

    @Test
    public void testEmptyResponseFailsEveryTopic() {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(response(0));

            DeletePartitionsResult result = env.adminClient().deletePartitions(Map.of(
                "first", PartitionsToDelete.decreaseTo(2), "second", PartitionsToDelete.decreaseTo(2)));

            TestUtils.assertFutureThrows(ApiException.class, result.values().get("first"));
            TestUtils.assertFutureThrows(ApiException.class, result.values().get("second"));
        }
    }

    @Test
    public void testResultForATopicThatWasNotRequestedIsIgnored() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(response(0,
                result("stranger", Errors.INVALID_PARTITIONS), result("orders", Errors.NONE)));

            DeletePartitionsResult result = env.adminClient().deletePartitions(
                Map.of("orders", PartitionsToDelete.decreaseTo(2)));

            assertNull(result.all().get(10, TimeUnit.SECONDS));
            assertEquals(Set.of("orders"), result.values().keySet());
        }
    }

    @Test
    public void testInvalidNamesFailWithoutFailingValidTopics() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(request -> {
                DeletePartitionsRequestData data = ((DeletePartitionsRequest) request).data();
                return data.topics().size() == 1 && data.topics().find("valid_topic") != null;
            }, response(0, result("valid_topic", Errors.NONE)));
            Map<String, PartitionsToDelete> counts = new HashMap<>();
            counts.put(null, PartitionsToDelete.decreaseTo(1));
            counts.put("", PartitionsToDelete.decreaseTo(1));
            counts.put("valid_topic", PartitionsToDelete.decreaseTo(2));

            DeletePartitionsResult result = env.adminClient().deletePartitions(counts);

            // The invalid names fail before anything is sent.
            assertTrue(result.values().get(null).isDone());
            assertTrue(result.values().get("").isDone());
            assertEquals("The given topic name 'null' cannot be represented in a request.",
                TestUtils.assertFutureThrows(InvalidTopicException.class, result.values().get(null)).getMessage());
            assertEquals("The given topic name '' cannot be represented in a request.",
                TestUtils.assertFutureThrows(InvalidTopicException.class, result.values().get("")).getMessage());
            assertNull(result.values().get("valid_topic").get(10, TimeUnit.SECONDS));
            TestUtils.assertFutureThrows(InvalidTopicException.class, result.all());

            // The I/O thread is still working.
            env.kafkaClient().prepareResponse(response(0, result("another_topic", Errors.NONE)));
            assertNull(env.adminClient().deletePartitions(Map.of("another_topic", PartitionsToDelete.decreaseTo(1)))
                .all().get(10, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testOnlyInvalidNamesSendNoRequest() {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            Map<String, PartitionsToDelete> counts = new HashMap<>();
            counts.put(null, PartitionsToDelete.decreaseTo(1));
            counts.put("", PartitionsToDelete.decreaseTo(1));

            DeletePartitionsResult result = env.adminClient().deletePartitions(counts);

            assertTrue(result.values().get(null).isDone());
            assertTrue(result.values().get("").isDone());
            TestUtils.assertFutureThrows(InvalidTopicException.class, result.values().get(null));
            TestUtils.assertFutureThrows(InvalidTopicException.class, result.values().get(""));
            assertEquals(0, env.kafkaClient().inFlightRequestCount());
        }
    }

    @Test
    public void testEmptyRequestSendsNothingAndSucceeds() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            DeletePartitionsResult result = env.adminClient().deletePartitions(Collections.emptyMap());

            assertTrue(result.values().isEmpty());
            assertNull(result.all().get(10, TimeUnit.SECONDS));
            assertEquals(0, env.kafkaClient().inFlightRequestCount());
        }
    }

    @Test
    public void testResultDoesNotExposeTheCallersMap() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(response(0, result("orders", Errors.NONE)));
            Map<String, PartitionsToDelete> counts = new HashMap<>();
            counts.put("orders", PartitionsToDelete.decreaseTo(2));

            DeletePartitionsResult result = env.adminClient().deletePartitions(counts);
            counts.put("later", PartitionsToDelete.decreaseTo(1));

            assertEquals(Set.of("orders"), result.values().keySet());
            assertNotSame(counts, result.values());
            assertNull(result.all().get(10, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testQuotaViolationIsRetriedByDefault() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            List<DeletePartitionsRequestData> requests = new ArrayList<>();
            env.kafkaClient().prepareResponse(capture(requests),
                response(1000, result("orders", Errors.THROTTLING_QUOTA_EXCEEDED)));
            env.kafkaClient().prepareResponse(capture(requests), response(0, result("orders", Errors.NONE)));

            assertTrue(new DeletePartitionsOptions().shouldRetryOnQuotaViolation());
            assertNull(env.adminClient().deletePartitions(Map.of("orders", PartitionsToDelete.decreaseTo(2)))
                .all().get(10, TimeUnit.SECONDS));
            assertEquals(2, requests.size());
            assertEquals(requests.get(0).topics(), requests.get(1).topics());
        }
    }

    @Test
    public void testQuotaRetryResubmitsOnlyThrottledTopicsWithTheOriginalRequest() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            DeletePartitionsOptions options = new DeletePartitionsOptions().validateOnly(true);
            PartitionsToDelete throttledTarget = PartitionsToDelete.decreaseTo(3).allowCompacted(true);
            List<DeletePartitionsRequestData> requests = new ArrayList<>();
            env.kafkaClient().prepareResponse(request -> {
                requests.add(((DeletePartitionsRequest) request).data().duplicate());
                // The retries must use what the caller passed, not what these objects hold later.
                options.validateOnly(false).retryOnQuotaViolation(false);
                throttledTarget.allowCompacted(false);
                return true;
            }, response(1000,
                result("accepted_topic", Errors.NONE),
                result("throttled_topic", Errors.THROTTLING_QUOTA_EXCEEDED),
                result("unauthorized_topic", Errors.TOPIC_AUTHORIZATION_FAILED)));
            env.kafkaClient().prepareResponse(capture(requests),
                response(1000, result("throttled_topic", Errors.THROTTLING_QUOTA_EXCEEDED)));
            env.kafkaClient().prepareResponse(capture(requests), response(0, result("throttled_topic", Errors.NONE)));

            DeletePartitionsResult result = env.adminClient().deletePartitions(Map.of(
                "accepted_topic", PartitionsToDelete.decreaseTo(2),
                "throttled_topic", throttledTarget,
                "unauthorized_topic", PartitionsToDelete.decreaseTo(4)), options);

            assertNull(result.values().get("accepted_topic").get(10, TimeUnit.SECONDS));
            assertNull(result.values().get("throttled_topic").get(10, TimeUnit.SECONDS));
            TestUtils.assertFutureThrows(TopicAuthorizationException.class, result.values().get("unauthorized_topic"));
            assertEquals(3, requests.size());
            assertEquals(Set.of("accepted_topic", "throttled_topic", "unauthorized_topic"), topicNames(requests.get(0)));
            for (DeletePartitionsRequestData request : requests.subList(1, requests.size())) {
                assertEquals(Set.of("throttled_topic"), topicNames(request));
                assertEquals(3, request.topics().find("throttled_topic").count());
                assertTrue(request.topics().find("throttled_topic").allowCompacted());
                assertTrue(request.validateOnly());
            }
        }
    }

    @Test
    public void testSeveralThrottledTopicsAreRetriedTogether() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            List<DeletePartitionsRequestData> requests = new ArrayList<>();
            env.kafkaClient().prepareResponse(capture(requests), response(100,
                result("first", Errors.THROTTLING_QUOTA_EXCEEDED),
                result("second", Errors.THROTTLING_QUOTA_EXCEEDED),
                result("third", Errors.NONE)));
            env.kafkaClient().prepareResponse(capture(requests), response(100,
                result("first", Errors.NONE), result("second", Errors.THROTTLING_QUOTA_EXCEEDED)));
            env.kafkaClient().prepareResponse(capture(requests), response(0, result("second", Errors.NONE)));

            DeletePartitionsResult result = env.adminClient().deletePartitions(Map.of(
                "first", PartitionsToDelete.decreaseTo(1),
                "second", PartitionsToDelete.decreaseTo(2).allowCompacted(true),
                "third", PartitionsToDelete.decreaseTo(3)));

            assertNull(result.all().get(10, TimeUnit.SECONDS));
            assertEquals(3, requests.size());
            assertEquals(Set.of("first", "second"), topicNames(requests.get(1)));
            assertEquals(1, requests.get(1).topics().find("first").count());
            assertEquals(2, requests.get(1).topics().find("second").count());
            assertFalse(requests.get(1).topics().find("first").allowCompacted());
            assertTrue(requests.get(1).topics().find("second").allowCompacted());
            assertEquals(Set.of("second"), topicNames(requests.get(2)));
        }
    }

    @Test
    public void testQuotaViolationIsNotRetriedWhenDisabled() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(response(1200,
                result("accepted_topic", Errors.NONE),
                result("throttled_topic", Errors.THROTTLING_QUOTA_EXCEEDED, "partition mutation quota exceeded")));
            DeletePartitionsOptions options = new DeletePartitionsOptions().retryOnQuotaViolation(false);

            DeletePartitionsResult result = env.adminClient().deletePartitions(Map.of(
                "accepted_topic", PartitionsToDelete.decreaseTo(2),
                "throttled_topic", PartitionsToDelete.decreaseTo(3)), options);

            assertNull(result.values().get("accepted_topic").get(10, TimeUnit.SECONDS));
            ThrottlingQuotaExceededException exception = TestUtils.assertFutureThrows(
                ThrottlingQuotaExceededException.class, result.values().get("throttled_topic"));
            assertEquals(1200, exception.throttleTimeMs());
            assertEquals("partition mutation quota exceeded", exception.getMessage());
            assertEquals(0, env.kafkaClient().inFlightRequestCount());
        }
    }

    @Test
    public void testQuotaViolationWithoutMessageUsesTheDefaultMessage() {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(response(7, result("throttled_topic", Errors.THROTTLING_QUOTA_EXCEEDED)));

            ThrottlingQuotaExceededException exception = TestUtils.assertFutureThrows(
                ThrottlingQuotaExceededException.class, env.adminClient().deletePartitions(
                    Map.of("throttled_topic", PartitionsToDelete.decreaseTo(3)),
                    new DeletePartitionsOptions().retryOnQuotaViolation(false)).all());
            assertEquals(7, exception.throttleTimeMs());
            assertEquals(Errors.THROTTLING_QUOTA_EXCEEDED.message(), exception.getMessage());
        }
    }

    @Test
    public void testQuotaRetryKeepsTheOriginalDeadlineAndTheRemainingThrottleTime() throws Exception {
        MockTime time = new MockTime();
        try (AdminClientUnitTestEnv env = mockClientEnv(time,
            AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "60000")) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(request -> {
                time.sleep(40000);
                return true;
            }, response(25000,
                result("accepted_topic", Errors.NONE),
                result("throttled_topic", Errors.THROTTLING_QUOTA_EXCEEDED, "partition mutation quota exceeded")));

            DeletePartitionsResult result = env.adminClient().deletePartitions(Map.of(
                "accepted_topic", PartitionsToDelete.decreaseTo(2),
                "throttled_topic", PartitionsToDelete.decreaseTo(3)));

            assertNull(result.values().get("accepted_topic").get(10, TimeUnit.SECONDS));
            TestUtils.waitForCondition(() -> result.values().get("throttled_topic").isDone() ||
                    env.kafkaClient().inFlightRequestCount() == 1,
                "The throttled partition deletion was not retried");
            assertFalse(result.values().get("throttled_topic").isDone());
            // The retry started 40 s into the 60 s deadline. 20 s later the deadline of the first call has passed.
            time.sleep(20001);

            ExecutionException failure = assertThrows(ExecutionException.class,
                () -> result.values().get("throttled_topic").get(10, TimeUnit.SECONDS));
            ThrottlingQuotaExceededException exception = assertInstanceOf(
                ThrottlingQuotaExceededException.class, failure.getCause());
            assertEquals(4999, exception.throttleTimeMs());
            assertEquals("partition mutation quota exceeded", exception.getMessage());
        }
    }

    @Test
    public void testRemainingThrottleTimeIsNeverNegative() throws Exception {
        MockTime time = new MockTime();
        try (AdminClientUnitTestEnv env = mockClientEnv(time,
            AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "60000")) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(response(1000, result("throttled_topic", Errors.THROTTLING_QUOTA_EXCEEDED)));
            env.kafkaClient().prepareResponse(response(1000, result("throttled_topic", Errors.THROTTLING_QUOTA_EXCEEDED)));

            DeletePartitionsResult result = env.adminClient().deletePartitions(
                Map.of("throttled_topic", PartitionsToDelete.decreaseTo(3)));

            TestUtils.waitForCondition(() -> env.kafkaClient().numAwaitingResponses() == 0,
                "Failed awaiting DeletePartitions requests");
            TestUtils.waitForCondition(() -> env.kafkaClient().inFlightRequestCount() == 1,
                "Failed awaiting the next DeletePartitions request");
            time.sleep(60001);

            ThrottlingQuotaExceededException exception = TestUtils.assertFutureThrows(
                ThrottlingQuotaExceededException.class, result.values().get("throttled_topic"));
            assertEquals(0, exception.throttleTimeMs());
        }
    }

    @Test
    public void testRequestTimesOutWhenTheControllerDoesNotAnswer() throws Exception {
        MockTime time = new MockTime();
        try (AdminClientUnitTestEnv env = mockClientEnv(time,
            AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "60000")) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());

            DeletePartitionsResult result = env.adminClient().deletePartitions(Map.of(
                "first", PartitionsToDelete.decreaseTo(2), "second", PartitionsToDelete.decreaseTo(2)),
                new DeletePartitionsOptions().timeoutMs(5000));

            TestUtils.waitForCondition(() -> env.kafkaClient().inFlightRequestCount() == 1,
                "The DeletePartitions request was not sent");
            assertFalse(result.all().isDone());
            time.sleep(5001);

            TestUtils.assertFutureThrows(TimeoutException.class, result.values().get("first"));
            TestUtils.assertFutureThrows(TimeoutException.class, result.values().get("second"));
        }
    }

    @Test
    public void testDeadlineDuringAQuotaRetryFailsOnlyTheThrottledTopic() throws Exception {
        MockTime time = new MockTime();
        try (AdminClientUnitTestEnv env = mockClientEnv(time,
            AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "60000")) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(response(500,
                result("throttled", Errors.THROTTLING_QUOTA_EXCEEDED, "quota"), result("accepted", Errors.NONE)));

            DeletePartitionsResult result = env.adminClient().deletePartitions(Map.of(
                "throttled", PartitionsToDelete.decreaseTo(2), "accepted", PartitionsToDelete.decreaseTo(2)));

            assertNull(result.values().get("accepted").get(10, TimeUnit.SECONDS));
            TestUtils.waitForCondition(() -> env.kafkaClient().inFlightRequestCount() == 1,
                "The throttled topic was not retried");
            time.sleep(60001);

            // The deadline passes while the retry is in flight: the caller sees why the topic was not accepted.
            ThrottlingQuotaExceededException exception = TestUtils.assertFutureThrows(
                ThrottlingQuotaExceededException.class, result.values().get("throttled"));
            assertEquals("quota", exception.getMessage());
            // The topic that was accepted by the first response stays accepted.
            assertNull(result.values().get("accepted").get(10, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testRequestTimeoutFieldIsBoundedByTheOptionTimeout() throws Exception {
        MockTime time = new MockTime();
        try (AdminClientUnitTestEnv env = mockClientEnv(time)) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            List<DeletePartitionsRequestData> requests = new ArrayList<>();
            env.kafkaClient().prepareResponse(capture(requests), response(0, result("orders", Errors.NONE)));
            env.kafkaClient().prepareResponse(capture(requests), response(0, result("orders", Errors.NONE)));

            assertNull(env.adminClient().deletePartitions(Map.of("orders", PartitionsToDelete.decreaseTo(2)),
                new DeletePartitionsOptions().timeoutMs(300)).all().get(10, TimeUnit.SECONDS));
            assertNull(env.adminClient().deletePartitions(Map.of("orders", PartitionsToDelete.decreaseTo(2)))
                .all().get(10, TimeUnit.SECONDS));

            // The mock clock does not advance, so the whole option timeout is left for the first request.
            assertEquals(300, requests.get(0).timeoutMs());
            // Without the option the request timeout of the client (1000 ms in this environment) applies.
            assertEquals(1000, requests.get(1).timeoutMs());
        }
    }

    @Test
    public void testNotControllerIsRetriedAfterAMetadataRefresh() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            List<DeletePartitionsRequestData> requests = new ArrayList<>();
            Node oldController = env.cluster().nodeById(0);
            Node newController = env.cluster().nodeById(1);
            env.kafkaClient().prepareResponseFrom(capture(requests),
                response(0, result("orders", Errors.NOT_CONTROLLER)), oldController);
            env.kafkaClient().prepareResponse(RequestTestUtils.metadataResponse(env.cluster().nodes(),
                env.cluster().clusterResource().clusterId(), newController.id(), Collections.emptyList()));
            env.kafkaClient().prepareResponseFrom(capture(requests),
                response(0, result("orders", Errors.NONE)), newController);

            assertNull(env.adminClient().deletePartitions(
                Map.of("orders", PartitionsToDelete.decreaseTo(3).allowCompacted(true)),
                new DeletePartitionsOptions().validateOnly(true)).all().get(10, TimeUnit.SECONDS));

            assertEquals(2, requests.size());
            assertEquals(requests.get(0).topics(), requests.get(1).topics());
            assertTrue(requests.get(1).validateOnly());
            assertTrue(requests.get(1).topics().find("orders").allowCompacted());
        }
    }

    @Test
    public void testNotControllerForOneTopicRetriesTheWholeRequest() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            List<DeletePartitionsRequestData> requests = new ArrayList<>();
            env.kafkaClient().prepareResponse(capture(requests),
                response(0, result("first", Errors.NONE), result("second", Errors.NOT_CONTROLLER)));
            env.kafkaClient().prepareResponse(RequestTestUtils.metadataResponse(env.cluster().nodes(),
                env.cluster().clusterResource().clusterId(), 1, Collections.emptyList()));
            env.kafkaClient().prepareResponse(capture(requests),
                response(0, result("first", Errors.NONE), result("second", Errors.NONE)));

            DeletePartitionsResult result = env.adminClient().deletePartitions(Map.of(
                "first", PartitionsToDelete.decreaseTo(1), "second", PartitionsToDelete.decreaseTo(2)));

            assertNull(result.all().get(10, TimeUnit.SECONDS));
            // The first answer is discarded as a whole, so both topics are sent again. The controller
            // answers the repeated request for the first topic with success.
            assertEquals(2, requests.size());
            assertEquals(Set.of("first", "second"), topicNames(requests.get(1)));
        }
    }

    @Test
    public void testDirectControllerConnectionIsNotSupported() {
        // Like createPartitions, the call has to go through a broker, which forwards it to the controller.
        try (AdminClientUnitTestEnv env = mockClientEnv(AdminClientConfig.BOOTSTRAP_CONTROLLERS_CONFIG, "dummy")) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());

            DeletePartitionsResult result = env.adminClient().deletePartitions(
                Map.of("orders", PartitionsToDelete.decreaseTo(3)));

            TestUtils.assertFutureThrows(UnsupportedEndpointTypeException.class, result.values().get("orders"));
            TestUtils.assertFutureThrows(UnsupportedEndpointTypeException.class,
                env.adminClient().createPartitions(Map.of("orders", NewPartitions.increaseTo(3))).all());
            assertEquals(0, env.kafkaClient().inFlightRequestCount());
        }
    }

    @Test
    public void testNotLeaderOrFollowerThroughABrokerIsReportedToTheCaller() {
        // Through a broker the error is not expected for this API, and it is not retried.
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(response(0, result("orders", Errors.NOT_LEADER_OR_FOLLOWER)));

            TestUtils.assertFutureThrows(NotLeaderOrFollowerException.class,
                env.adminClient().deletePartitions(Map.of("orders", PartitionsToDelete.decreaseTo(3))).all());
        }
    }

    @Test
    public void testDisconnectIsRetriedWithTheSameRequest() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            List<DeletePartitionsRequestData> requests = new ArrayList<>();
            env.kafkaClient().prepareResponse(capture(requests), response(0, result("orders", Errors.NONE)), true);
            env.kafkaClient().prepareResponse(capture(requests), response(0, result("orders", Errors.NONE)));

            assertNull(env.adminClient().deletePartitions(
                Map.of("orders", PartitionsToDelete.decreaseTo(4).allowCompacted(true))).all().get(10, TimeUnit.SECONDS));

            assertEquals(2, requests.size());
            assertEquals(requests.get(0).topics(), requests.get(1).topics());
            assertEquals(4, requests.get(1).topics().find("orders").count());
        }
    }

    @Test
    public void testAuthenticationFailureFailsEveryTopic() {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().createPendingAuthenticationError(env.cluster().controller(), TimeUnit.DAYS.toMillis(1));
            env.kafkaClient().prepareResponse(response(0, result("first", Errors.NONE), result("second", Errors.NONE)));

            DeletePartitionsResult result = env.adminClient().deletePartitions(Map.of(
                "first", PartitionsToDelete.decreaseTo(2), "second", PartitionsToDelete.decreaseTo(2)),
                new DeletePartitionsOptions().timeoutMs(1000));

            TestUtils.assertFutureThrows(SaslAuthenticationException.class, result.values().get("first"));
            TestUtils.assertFutureThrows(SaslAuthenticationException.class, result.values().get("second"));
        }
    }

    @Test
    public void testUnsupportedVersionResponseFailsEveryTopic() {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareUnsupportedVersionResponse(request -> request instanceof DeletePartitionsRequest);

            DeletePartitionsResult result = env.adminClient().deletePartitions(Map.of(
                "first", PartitionsToDelete.decreaseTo(2), "second", PartitionsToDelete.decreaseTo(2)));

            TestUtils.assertFutureThrows(UnsupportedVersionException.class, result.values().get("first"));
            TestUtils.assertFutureThrows(UnsupportedVersionException.class, result.values().get("second"));
            TestUtils.assertFutureThrows(UnsupportedVersionException.class, result.all());
        }
    }

    @Test
    public void testBrokerWithoutTheApiFailsWithUnsupportedVersion() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            // A broker that predates the API does not list its key.
            List<ApiVersion> versions = ApiKeys.clientApis().stream()
                .filter(apiKey -> apiKey != ApiKeys.DELETE_PARTITIONS)
                .map(ApiVersionsResponse::toApiVersion)
                .collect(Collectors.toList());
            env.kafkaClient().setNodeApiVersions(new NodeApiVersions(versions, Collections.emptyList()));
            // The mock client only evaluates a request against a prepared response.
            env.kafkaClient().prepareResponse(response(0, result("orders", Errors.NONE)));

            TestUtils.assertFutureThrows(UnsupportedVersionException.class, env.adminClient().deletePartitions(
                Map.of("orders", PartitionsToDelete.decreaseTo(2))).all());

            // Other calls are not affected.
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(response(0, result("orders", Errors.NONE)));
            assertNull(env.adminClient().deletePartitions(Map.of("orders", PartitionsToDelete.decreaseTo(2)))
                .all().get(10, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testOneArgumentOverloadUsesDefaultOptions() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            List<DeletePartitionsRequestData> requests = new ArrayList<>();
            env.kafkaClient().prepareResponse(capture(requests),
                response(10, result("orders", Errors.THROTTLING_QUOTA_EXCEEDED)));
            env.kafkaClient().prepareResponse(capture(requests), response(0, result("orders", Errors.NONE)));

            // Default options: no validate-only, and quota violations are retried.
            assertNull(env.adminClient().deletePartitions(Map.of("orders", PartitionsToDelete.decreaseTo(2)))
                .all().get(10, TimeUnit.SECONDS));

            assertEquals(2, requests.size());
            assertFalse(requests.get(0).validateOnly());
            assertFalse(requests.get(1).validateOnly());
        }
    }

    @Test
    public void testManyTopicsInOneRequest() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            Map<String, PartitionsToDelete> counts = new HashMap<>();
            DeletePartitionsTopicResult[] results = new DeletePartitionsTopicResult[50];
            for (int i = 0; i < 50; i++) {
                counts.put("topic-" + i, PartitionsToDelete.decreaseTo(i + 1).allowCompacted(i % 2 == 0));
                results[i] = result("topic-" + i, i % 5 == 0 ? Errors.INVALID_PARTITIONS : Errors.NONE);
            }
            List<DeletePartitionsRequestData> requests = new ArrayList<>();
            env.kafkaClient().prepareResponse(capture(requests), response(0, results));

            DeletePartitionsResult result = env.adminClient().deletePartitions(counts);

            for (int i = 0; i < 50; i++) {
                KafkaFuture<Void> future = result.values().get("topic-" + i);
                if (i % 5 == 0)
                    TestUtils.assertFutureThrows(InvalidPartitionsException.class, future);
                else
                    assertNull(future.get(10, TimeUnit.SECONDS));
                DeletePartitionsTopic topic = requests.get(0).topics().find("topic-" + i);
                assertEquals(i + 1, topic.count());
                assertEquals(i % 2 == 0, topic.allowCompacted());
            }
            assertEquals(1, requests.size());
        }
    }

    /**
     * Records a copy of every DeletePartitions request that the mock client matches.
     */
    private static MockClient.RequestMatcher capture(List<DeletePartitionsRequestData> requests) {
        return request -> {
            if (!(request instanceof DeletePartitionsRequest))
                return false;
            requests.add(((DeletePartitionsRequest) request).data().duplicate());
            return true;
        };
    }

    private static Set<String> topicNames(DeletePartitionsRequestData request) {
        Set<String> names = new HashSet<>();
        request.topics().forEach(topic -> names.add(topic.name()));
        return names;
    }

    private static DeletePartitionsResponse response(int throttleTimeMs, DeletePartitionsTopicResult... topics) {
        return new DeletePartitionsResponse(new DeletePartitionsResponseData()
            .setThrottleTimeMs(throttleTimeMs)
            .setResults(Arrays.asList(topics)));
    }

    private static DeletePartitionsTopicResult result(String name, Errors error) {
        return result(name, error, null);
    }

    private static DeletePartitionsTopicResult result(String name, Errors error, String errorMessage) {
        return new DeletePartitionsTopicResult()
            .setName(name)
            .setErrorCode(error.code())
            .setErrorMessage(errorMessage);
    }
}
