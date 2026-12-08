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
package org.apache.kafka.common.requests;

import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.message.DeletePartitionsRequestData;
import org.apache.kafka.common.message.DeletePartitionsRequestData.DeletePartitionsTopic;
import org.apache.kafka.common.message.DeletePartitionsRequestDataJsonConverter;
import org.apache.kafka.common.message.DeletePartitionsResponseData.DeletePartitionsTopicResult;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DeletePartitionsRequestTest {

    @Test
    void testOnlyVersionZeroExists() {
        assertEquals(0, ApiKeys.DELETE_PARTITIONS.oldestVersion());
        assertEquals(0, ApiKeys.DELETE_PARTITIONS.latestVersion());
        assertEquals(0, DeletePartitionsRequestData.LOWEST_SUPPORTED_VERSION);
        assertEquals(0, DeletePartitionsRequestData.HIGHEST_SUPPORTED_VERSION);
        // Flexible from the first version: request header v2.
        assertEquals(2, ApiKeys.DELETE_PARTITIONS.requestHeaderVersion((short) 0));
    }

    @Test
    void testFieldDefaults() {
        DeletePartitionsRequestData data = new DeletePartitionsRequestData();
        assertTrue(data.topics().isEmpty());
        assertEquals(0, data.timeoutMs());
        assertFalse(data.validateOnly());

        DeletePartitionsTopic topic = new DeletePartitionsTopic();
        assertEquals("", topic.name());
        assertEquals(0, topic.count());
        assertFalse(topic.allowCompacted(), "AllowCompacted must default to false");
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void testRoundTrip(boolean validateOnly, boolean allowCompacted) {
        for (short version : ApiKeys.DELETE_PARTITIONS.allVersions()) {
            DeletePartitionsRequestData data = new DeletePartitionsRequestData()
                .setTimeoutMs(30000)
                .setValidateOnly(validateOnly);
            data.topics().add(new DeletePartitionsTopic().setName("orders").setCount(7).setAllowCompacted(allowCompacted));
            data.topics().add(new DeletePartitionsTopic().setName("payments").setCount(1));
            DeletePartitionsRequest request = new DeletePartitionsRequest.Builder(data).build(version);

            DeletePartitionsRequest parsed = DeletePartitionsRequest.parse(request.serialize(), version);

            assertEquals(version, parsed.version());
            assertEquals(ApiKeys.DELETE_PARTITIONS, parsed.apiKey());
            assertEquals(data, parsed.data());
            assertEquals(validateOnly, parsed.data().validateOnly());
            assertEquals(30000, parsed.data().timeoutMs());
            assertEquals(7, parsed.data().topics().find("orders").count());
            assertEquals(allowCompacted, parsed.data().topics().find("orders").allowCompacted());
            assertEquals(1, parsed.data().topics().find("payments").count());
            assertFalse(parsed.data().topics().find("payments").allowCompacted());
        }
    }

    @Test
    void testAllowCompactedIsKeptPerTopic() {
        DeletePartitionsRequestData data = new DeletePartitionsRequestData().setValidateOnly(true);
        data.topics().add(new DeletePartitionsTopic().setName("plain-topic").setCount(2));
        data.topics().add(new DeletePartitionsTopic().setName("compacted-topic").setCount(1).setAllowCompacted(true));
        DeletePartitionsRequest request = new DeletePartitionsRequest.Builder(data).build((short) 0);

        DeletePartitionsRequest parsed = DeletePartitionsRequest.parse(request.serialize(), (short) 0);

        assertTrue(parsed.data().validateOnly());
        assertFalse(parsed.data().topics().find("plain-topic").allowCompacted());
        assertTrue(parsed.data().topics().find("compacted-topic").allowCompacted());
        assertEquals(data, parsed.data());
    }

    @ParameterizedTest
    @ValueSource(ints = {Integer.MIN_VALUE, -1, 0, 1, Integer.MAX_VALUE})
    void testCountIsNotValidatedBySerialization(int count) {
        // The controller validates the count. The wire format carries any int32.
        DeletePartitionsRequestData data = new DeletePartitionsRequestData().setTimeoutMs(count);
        data.topics().add(new DeletePartitionsTopic().setName("orders").setCount(count));
        DeletePartitionsRequest request = new DeletePartitionsRequest.Builder(data).build((short) 0);

        DeletePartitionsRequestData parsed = DeletePartitionsRequest.parse(request.serialize(), (short) 0).data();

        assertEquals(count, parsed.topics().find("orders").count());
        assertEquals(count, parsed.timeoutMs());
    }

    @Test
    void testEmptyRequestRoundTrip() {
        DeletePartitionsRequestData data = new DeletePartitionsRequestData();
        DeletePartitionsRequest request = new DeletePartitionsRequest.Builder(data).build((short) 0);

        DeletePartitionsRequest parsed = DeletePartitionsRequest.parse(request.serialize(), (short) 0);

        assertEquals(data, parsed.data());
        assertTrue(parsed.data().topics().isEmpty());
    }

    @Test
    void testTopicNameIsTheKeyOfTheRequestCollection() {
        DeletePartitionsRequestData data = new DeletePartitionsRequestData();
        data.topics().add(new DeletePartitionsTopic().setName("orders").setCount(3));
        data.topics().add(new DeletePartitionsTopic().setName("payments").setCount(1));

        assertEquals(3, data.topics().find("orders").count());
        assertEquals(1, data.topics().find("payments").count());
        assertNull(data.topics().find("missing"));
    }

    @Test
    void testDuplicateTopicNamesSurviveSerialization() {
        // The collection does not reject a second entry with the same name, so a client can put the same
        // name on the wire twice. The controller has to see both entries to answer INVALID_REQUEST for it.
        DeletePartitionsRequestData data = new DeletePartitionsRequestData();
        assertTrue(data.topics().add(new DeletePartitionsTopic().setName("orders").setCount(3)));
        assertTrue(data.topics().add(new DeletePartitionsTopic().setName("orders").setCount(1).setAllowCompacted(true)));
        DeletePartitionsRequest request = new DeletePartitionsRequest.Builder(data).build((short) 0);

        DeletePartitionsRequestData parsed = DeletePartitionsRequest.parse(request.serialize(), (short) 0).data();

        assertEquals(2, parsed.topics().size());
        List<Integer> counts = new ArrayList<>();
        parsed.topics().findAll("orders").forEach(topic -> counts.add(topic.count()));
        assertEquals(List.of(3, 1), counts);
    }

    @Test
    void testParseRequestDispatchesToDeletePartitions() {
        DeletePartitionsRequestData data = new DeletePartitionsRequestData().setTimeoutMs(5);
        data.topics().add(new DeletePartitionsTopic().setName("orders").setCount(2).setAllowCompacted(true));
        ByteBufferAccessor serialized = new DeletePartitionsRequest.Builder(data).build((short) 0).serialize();

        AbstractRequest parsed = AbstractRequest.parseRequest(ApiKeys.DELETE_PARTITIONS, (short) 0, serialized).request;

        assertEquals(DeletePartitionsRequest.class, parsed.getClass());
        assertEquals(data, parsed.data());
    }

    @Test
    void testJsonRoundTrip() {
        DeletePartitionsRequestData data = new DeletePartitionsRequestData().setTimeoutMs(1000).setValidateOnly(true);
        data.topics().add(new DeletePartitionsTopic().setName("orders").setCount(2).setAllowCompacted(true));

        assertEquals(data, DeletePartitionsRequestDataJsonConverter.read(
            DeletePartitionsRequestDataJsonConverter.write(data, (short) 0), (short) 0));
    }

    @Test
    void testBuilderDescribesTheRequest() {
        DeletePartitionsRequestData data = new DeletePartitionsRequestData().setValidateOnly(true);
        data.topics().add(new DeletePartitionsTopic().setName("orders").setCount(2).setAllowCompacted(true));
        DeletePartitionsRequest.Builder builder = new DeletePartitionsRequest.Builder(data);

        assertEquals(ApiKeys.DELETE_PARTITIONS, builder.apiKey());
        assertEquals(0, builder.oldestAllowedVersion());
        assertEquals(0, builder.latestAllowedVersion());
        assertEquals(data.toString(), builder.toString());
        assertTrue(builder.toString().contains("orders"));
        assertTrue(builder.toString().contains("allowCompacted=true"));
        assertTrue(builder.toString().contains("validateOnly=true"));
    }

    @Test
    void testErrorResponseNamesEveryTopicWithTheErrorAndItsMessage() {
        DeletePartitionsRequestData data = new DeletePartitionsRequestData();
        data.topics().add(new DeletePartitionsTopic().setName("orders").setCount(2));
        data.topics().add(new DeletePartitionsTopic().setName("payments").setCount(1));
        DeletePartitionsRequest request = new DeletePartitionsRequest.Builder(data).build((short) 0);

        DeletePartitionsResponse response = (DeletePartitionsResponse) request.getErrorResponse(
            31, new InvalidPartitionsException("too many"));

        assertEquals(31, response.throttleTimeMs());
        assertEquals(2, response.data().results().size());
        List<String> names = new ArrayList<>();
        for (DeletePartitionsTopicResult result : response.data().results()) {
            names.add(result.name());
            assertEquals(Errors.INVALID_PARTITIONS.code(), result.errorCode());
            assertEquals("too many", result.errorMessage());
        }
        assertEquals(List.of("orders", "payments"), names);
        assertEquals(Map.of(Errors.INVALID_PARTITIONS, 2), response.errorCounts());
    }

    @ParameterizedTest
    @EnumSource(value = Errors.class, names = {"UNSUPPORTED_VERSION", "NOT_CONTROLLER", "TOPIC_AUTHORIZATION_FAILED",
        "CLUSTER_AUTHORIZATION_FAILED", "REQUEST_TIMED_OUT", "THROTTLING_QUOTA_EXCEEDED", "TOPIC_DELETION_DISABLED",
        "INVALID_REQUEST", "UNKNOWN_TOPIC_OR_PARTITION", "INVALID_TOPIC_EXCEPTION", "UNKNOWN_SERVER_ERROR"})
    void testErrorResponseForEveryRequestLevelError(Errors error) {
        DeletePartitionsRequestData data = new DeletePartitionsRequestData();
        data.topics().add(new DeletePartitionsTopic().setName("orders").setCount(2));
        DeletePartitionsRequest request = new DeletePartitionsRequest.Builder(data).build((short) 0);

        DeletePartitionsResponse response = (DeletePartitionsResponse) request.getErrorResponse(0, error.exception());

        assertEquals(0, response.throttleTimeMs());
        assertEquals(error.code(), response.data().results().get(0).errorCode());
        assertEquals(Map.of(error, 1), response.errorCounts());
        // The response can be sent and read back.
        assertEquals(response.data(), DeletePartitionsResponse.parse(response.serialize((short) 0), (short) 0).data());
    }

    @Test
    void testErrorResponseWithoutThrottleTimeOverload() {
        DeletePartitionsRequestData data = new DeletePartitionsRequestData();
        data.topics().add(new DeletePartitionsTopic().setName("orders").setCount(2));
        DeletePartitionsRequest request = new DeletePartitionsRequest.Builder(data).build((short) 0);

        DeletePartitionsResponse response = (DeletePartitionsResponse) request.getErrorResponse(
            new TopicAuthorizationException("denied"));

        assertEquals(0, response.throttleTimeMs());
        assertEquals(Errors.TOPIC_AUTHORIZATION_FAILED.code(), response.data().results().get(0).errorCode());
    }

    @Test
    void testErrorResponseOfAnEmptyRequestHasNoResults() {
        DeletePartitionsRequest request = new DeletePartitionsRequest.Builder(new DeletePartitionsRequestData()).build((short) 0);

        DeletePartitionsResponse response = (DeletePartitionsResponse) request.getErrorResponse(
            5, new UnsupportedVersionException("unsupported"));

        assertTrue(response.data().results().isEmpty());
        assertTrue(response.errorCounts().isEmpty());
        assertEquals(5, response.throttleTimeMs());
    }

    @Test
    void testUnsupportedVersionIsRejected() {
        DeletePartitionsRequestData data = new DeletePartitionsRequestData();
        data.topics().add(new DeletePartitionsTopic().setName("orders").setCount(2));

        assertThrows(UnsupportedVersionException.class,
            () -> new DeletePartitionsRequest.Builder(data).build((short) 1).serialize());
    }
}
