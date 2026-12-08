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

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.ConfirmPartitionDrainResponseData;
import org.apache.kafka.common.message.ConfirmPartitionDrainResponseData.PartitionData;
import org.apache.kafka.common.message.ConfirmPartitionDrainResponseData.TopicData;
import org.apache.kafka.common.message.ConfirmPartitionDrainResponseDataJsonConverter;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConfirmPartitionDrainResponseTest {

    @Test
    void testOnlyVersionZeroExists() {
        assertEquals(0, ConfirmPartitionDrainResponseData.LOWEST_SUPPORTED_VERSION);
        assertEquals(0, ConfirmPartitionDrainResponseData.HIGHEST_SUPPORTED_VERSION);
        assertEquals(1, ApiKeys.CONFIRM_PARTITION_DRAIN.responseHeaderVersion((short) 0));
    }

    @Test
    void testFieldDefaults() {
        ConfirmPartitionDrainResponseData data = new ConfirmPartitionDrainResponseData();
        assertEquals(0, data.throttleTimeMs());
        assertEquals(Errors.NONE.code(), data.errorCode());
        assertTrue(data.topics().isEmpty());
        assertEquals(Uuid.ZERO_UUID, new TopicData().topicId());
        assertEquals(0, new PartitionData().partitionIndex());
        assertEquals(Errors.NONE.code(), new PartitionData().errorCode());
    }

    @Test
    void testRoundTrip() {
        Uuid topicId = Uuid.randomUuid();
        ConfirmPartitionDrainResponseData data = new ConfirmPartitionDrainResponseData().setThrottleTimeMs(5);
        data.topics().add(new TopicData().setTopicId(topicId).setPartitions(List.of(
            new PartitionData().setPartitionIndex(3),
            new PartitionData().setPartitionIndex(4).setErrorCode(Errors.FENCED_LEADER_EPOCH.code()))));
        ConfirmPartitionDrainResponse response = new ConfirmPartitionDrainResponse(data);

        ConfirmPartitionDrainResponse parsed = ConfirmPartitionDrainResponse.parse(response.serialize((short) 0), (short) 0);

        assertEquals(data, parsed.data());
        assertEquals(ApiKeys.CONFIRM_PARTITION_DRAIN, parsed.apiKey());
        assertEquals(5, parsed.throttleTimeMs());
        assertEquals(topicId, parsed.data().topics().get(0).topicId());
        assertEquals(Errors.FENCED_LEADER_EPOCH.code(), parsed.data().topics().get(0).partitions().get(1).errorCode());
    }

    @Test
    void testErrorCountsIncludeTheTopLevelErrorAndEveryPartition() {
        ConfirmPartitionDrainResponseData data = new ConfirmPartitionDrainResponseData();
        data.topics().add(new TopicData().setTopicId(Uuid.randomUuid()).setPartitions(List.of(
            new PartitionData().setPartitionIndex(3),
            new PartitionData().setPartitionIndex(4).setErrorCode(Errors.FENCED_LEADER_EPOCH.code()))));
        data.topics().add(new TopicData().setTopicId(Uuid.randomUuid()).setPartitions(List.of(
            new PartitionData().setPartitionIndex(0).setErrorCode(Errors.INVALID_UPDATE_VERSION.code()),
            new PartitionData().setPartitionIndex(1).setErrorCode(Errors.FENCED_LEADER_EPOCH.code()))));

        // The top-level NONE counts once, next to the one successful partition.
        assertEquals(Map.of(Errors.NONE, 2, Errors.FENCED_LEADER_EPOCH, 2, Errors.INVALID_UPDATE_VERSION, 1),
            new ConfirmPartitionDrainResponse(data).errorCounts());
    }

    @Test
    void testErrorCountsOfAnEmptyResponse() {
        assertEquals(Map.of(Errors.NONE, 1), new ConfirmPartitionDrainResponse(new ConfirmPartitionDrainResponseData()).errorCounts());
    }

    @Test
    void testErrorCountsOfATopLevelError() {
        ConfirmPartitionDrainResponseData data = new ConfirmPartitionDrainResponseData()
            .setErrorCode(Errors.STALE_BROKER_EPOCH.code());

        assertEquals(Map.of(Errors.STALE_BROKER_EPOCH, 1), new ConfirmPartitionDrainResponse(data).errorCounts());
    }

    @ParameterizedTest
    @EnumSource(value = Errors.class, names = {"NONE", "UNKNOWN_TOPIC_ID", "UNKNOWN_TOPIC_OR_PARTITION", "NOT_CONTROLLER",
        "FENCED_LEADER_EPOCH", "INVALID_UPDATE_VERSION", "INVALID_REQUEST"})
    void testEveryPartitionErrorOfTheApiRoundTrips(Errors error) {
        ConfirmPartitionDrainResponseData data = new ConfirmPartitionDrainResponseData();
        data.topics().add(new TopicData().setTopicId(Uuid.randomUuid()).setPartitions(List.of(
            new PartitionData().setPartitionIndex(9).setErrorCode(error.code()))));

        ConfirmPartitionDrainResponse parsed = ConfirmPartitionDrainResponse.parse(
            new ConfirmPartitionDrainResponse(data).serialize((short) 0), (short) 0);

        assertEquals(error, Errors.forCode(parsed.data().topics().get(0).partitions().get(0).errorCode()));
        assertEquals(error == Errors.NONE ? Map.of(Errors.NONE, 2) : Map.of(Errors.NONE, 1, error, 1), parsed.errorCounts());
    }

    @Test
    void testThrottleTimeCanBeSetAfterConstruction() {
        ConfirmPartitionDrainResponse response = new ConfirmPartitionDrainResponse(new ConfirmPartitionDrainResponseData());
        assertEquals(0, response.throttleTimeMs());

        response.maybeSetThrottleTimeMs(11);

        assertEquals(11, response.throttleTimeMs());
        assertEquals(11, ConfirmPartitionDrainResponse.parse(response.serialize((short) 0), (short) 0).throttleTimeMs());
    }

    @Test
    void testParseResponseDispatchesToConfirmPartitionDrain() {
        ConfirmPartitionDrainResponseData data = new ConfirmPartitionDrainResponseData().setErrorCode(Errors.NOT_CONTROLLER.code());

        AbstractResponse parsed = AbstractResponse.parseResponse(ApiKeys.CONFIRM_PARTITION_DRAIN,
            new ConfirmPartitionDrainResponse(data).serialize((short) 0), (short) 0);

        assertEquals(ConfirmPartitionDrainResponse.class, parsed.getClass());
        assertEquals(data, parsed.data());
    }

    @Test
    void testJsonRoundTrip() {
        ConfirmPartitionDrainResponseData data = new ConfirmPartitionDrainResponseData().setThrottleTimeMs(1)
            .setErrorCode(Errors.STALE_BROKER_EPOCH.code());
        data.topics().add(new TopicData().setTopicId(Uuid.randomUuid()).setPartitions(List.of(
            new PartitionData().setPartitionIndex(3).setErrorCode(Errors.INVALID_REQUEST.code()))));

        assertEquals(data, ConfirmPartitionDrainResponseDataJsonConverter.read(
            ConfirmPartitionDrainResponseDataJsonConverter.write(data, (short) 0), (short) 0));
    }
}
