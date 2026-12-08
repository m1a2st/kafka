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

import org.apache.kafka.common.message.DeletePartitionsResponseData;
import org.apache.kafka.common.message.DeletePartitionsResponseData.DeletePartitionsTopicResult;
import org.apache.kafka.common.message.DeletePartitionsResponseDataJsonConverter;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DeletePartitionsResponseTest {

    @Test
    void testOnlyVersionZeroExists() {
        assertEquals(0, DeletePartitionsResponseData.LOWEST_SUPPORTED_VERSION);
        assertEquals(0, DeletePartitionsResponseData.HIGHEST_SUPPORTED_VERSION);
        // Flexible from the first version: response header v1.
        assertEquals(1, ApiKeys.DELETE_PARTITIONS.responseHeaderVersion((short) 0));
    }

    @Test
    void testFieldDefaults() {
        DeletePartitionsResponseData data = new DeletePartitionsResponseData();
        assertEquals(0, data.throttleTimeMs());
        assertTrue(data.results().isEmpty());

        DeletePartitionsTopicResult result = new DeletePartitionsTopicResult();
        assertEquals("", result.name());
        assertEquals(Errors.NONE.code(), result.errorCode());
        assertNull(result.errorMessage(), "ErrorMessage must default to null");
    }

    @Test
    void testRoundTrip() {
        for (short version : ApiKeys.DELETE_PARTITIONS.allVersions()) {
            DeletePartitionsResponseData data = new DeletePartitionsResponseData().setThrottleTimeMs(42);
            data.results().add(new DeletePartitionsTopicResult().setName("accepted"));
            data.results().add(new DeletePartitionsTopicResult().setName("rejected")
                .setErrorCode(Errors.INVALID_PARTITIONS.code()).setErrorMessage("The topic has 3 partitions"));
            DeletePartitionsResponse response = new DeletePartitionsResponse(data);

            DeletePartitionsResponse parsed = DeletePartitionsResponse.parse(response.serialize(version), version);

            assertEquals(data, parsed.data());
            assertEquals(ApiKeys.DELETE_PARTITIONS, parsed.apiKey());
            assertEquals(42, parsed.throttleTimeMs());
            assertEquals(Errors.NONE.code(), parsed.data().results().get(0).errorCode());
            assertNull(parsed.data().results().get(0).errorMessage());
            assertEquals(Errors.INVALID_PARTITIONS.code(), parsed.data().results().get(1).errorCode());
            assertEquals("The topic has 3 partitions", parsed.data().results().get(1).errorMessage());
        }
    }

    @Test
    void testEmptyResponseRoundTrip() {
        DeletePartitionsResponse response = new DeletePartitionsResponse(new DeletePartitionsResponseData());

        DeletePartitionsResponse parsed = DeletePartitionsResponse.parse(response.serialize((short) 0), (short) 0);

        assertEquals(response.data(), parsed.data());
        assertTrue(parsed.errorCounts().isEmpty());
        assertEquals(0, parsed.throttleTimeMs());
    }

    @Test
    void testResultsAreNotKeyedByName() {
        // The same name can be answered twice, for example for a request that repeats a topic.
        DeletePartitionsResponseData data = new DeletePartitionsResponseData();
        data.results().add(new DeletePartitionsTopicResult().setName("orders").setErrorCode(Errors.INVALID_REQUEST.code()));
        data.results().add(new DeletePartitionsTopicResult().setName("orders").setErrorCode(Errors.INVALID_REQUEST.code()));
        DeletePartitionsResponse response = new DeletePartitionsResponse(data);

        DeletePartitionsResponse parsed = DeletePartitionsResponse.parse(response.serialize((short) 0), (short) 0);

        assertEquals(2, parsed.data().results().size());
        assertEquals(Map.of(Errors.INVALID_REQUEST, 2), parsed.errorCounts());
    }

    @Test
    void testErrorCountsCountEveryTopicResult() {
        DeletePartitionsResponseData data = new DeletePartitionsResponseData();
        data.results().add(new DeletePartitionsTopicResult().setName("a"));
        data.results().add(new DeletePartitionsTopicResult().setName("b"));
        data.results().add(new DeletePartitionsTopicResult().setName("c").setErrorCode(Errors.INVALID_PARTITIONS.code()));
        data.results().add(new DeletePartitionsTopicResult().setName("d").setErrorCode(Errors.THROTTLING_QUOTA_EXCEEDED.code()));
        data.results().add(new DeletePartitionsTopicResult().setName("e").setErrorCode(Errors.INVALID_PARTITIONS.code()));
        data.results().add(new DeletePartitionsTopicResult().setName("f").setErrorCode(Errors.TOPIC_DELETION_DISABLED.code()));

        assertEquals(Map.of(Errors.NONE, 2, Errors.INVALID_PARTITIONS, 2, Errors.THROTTLING_QUOTA_EXCEEDED, 1,
            Errors.TOPIC_DELETION_DISABLED, 1), new DeletePartitionsResponse(data).errorCounts());
    }

    @ParameterizedTest
    @EnumSource(value = Errors.class, names = {"NONE", "UNKNOWN_TOPIC_OR_PARTITION", "INVALID_TOPIC_EXCEPTION",
        "TOPIC_AUTHORIZATION_FAILED", "UNSUPPORTED_VERSION", "INVALID_PARTITIONS", "INVALID_REQUEST",
        "TOPIC_DELETION_DISABLED", "THROTTLING_QUOTA_EXCEEDED", "NOT_CONTROLLER", "REQUEST_TIMED_OUT"})
    void testEveryErrorOfTheApiRoundTrips(Errors error) {
        DeletePartitionsResponseData data = new DeletePartitionsResponseData();
        data.results().add(new DeletePartitionsTopicResult().setName("orders").setErrorCode(error.code())
            .setErrorMessage(error == Errors.NONE ? null : error.message()));
        DeletePartitionsResponse response = new DeletePartitionsResponse(data);

        DeletePartitionsResponse parsed = DeletePartitionsResponse.parse(response.serialize((short) 0), (short) 0);

        assertEquals(error, Errors.forCode(parsed.data().results().get(0).errorCode()));
        assertEquals(Map.of(error, 1), parsed.errorCounts());
    }

    @Test
    void testThrottleTimeCanBeSetAfterConstruction() {
        DeletePartitionsResponse response = new DeletePartitionsResponse(new DeletePartitionsResponseData());
        assertEquals(0, response.throttleTimeMs());
        assertEquals(AbstractResponse.DEFAULT_THROTTLE_TIME, response.throttleTimeMs());

        response.maybeSetThrottleTimeMs(1234);

        assertEquals(1234, response.throttleTimeMs());
        assertEquals(1234, response.data().throttleTimeMs());
        assertEquals(1234, DeletePartitionsResponse.parse(response.serialize((short) 0), (short) 0).throttleTimeMs());
    }

    @Test
    void testClientShouldThrottleFromVersionZero() {
        // Strict quota enforcement starts at version 0, so the client applies ThrottleTimeMs itself.
        DeletePartitionsResponse response = new DeletePartitionsResponse(new DeletePartitionsResponseData());
        assertTrue(response.shouldClientThrottle((short) 0));
    }

    @Test
    void testParseResponseDispatchesToDeletePartitions() {
        DeletePartitionsResponseData data = new DeletePartitionsResponseData().setThrottleTimeMs(3);
        data.results().add(new DeletePartitionsTopicResult().setName("orders"));

        AbstractResponse parsed = AbstractResponse.parseResponse(ApiKeys.DELETE_PARTITIONS,
            new DeletePartitionsResponse(data).serialize((short) 0), (short) 0);

        assertEquals(DeletePartitionsResponse.class, parsed.getClass());
        assertEquals(data, parsed.data());
    }

    @Test
    void testJsonRoundTrip() {
        DeletePartitionsResponseData data = new DeletePartitionsResponseData().setThrottleTimeMs(3);
        data.results().add(new DeletePartitionsTopicResult().setName("orders")
            .setErrorCode(Errors.INVALID_REQUEST.code()).setErrorMessage("compacted"));
        data.results().add(new DeletePartitionsTopicResult().setName("payments"));

        assertEquals(data, DeletePartitionsResponseDataJsonConverter.read(
            DeletePartitionsResponseDataJsonConverter.write(data, (short) 0), (short) 0));
    }

    @Test
    void testResultOrderIsPreserved() {
        DeletePartitionsResponseData data = new DeletePartitionsResponseData();
        List<String> names = List.of("zeta", "alpha", "mid");
        names.forEach(name -> data.results().add(new DeletePartitionsTopicResult().setName(name)));

        List<String> parsedNames = new ArrayList<>();
        DeletePartitionsResponse.parse(new DeletePartitionsResponse(data).serialize((short) 0), (short) 0)
            .data().results().forEach(result -> parsedNames.add(result.name()));

        assertEquals(names, parsedNames);
    }
}
