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
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData.PartitionData;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData.TopicData;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestDataJsonConverter;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConfirmPartitionDrainRequestTest {

    @Test
    void testOnlyVersionZeroExists() {
        assertEquals(0, ApiKeys.CONFIRM_PARTITION_DRAIN.oldestVersion());
        assertEquals(0, ApiKeys.CONFIRM_PARTITION_DRAIN.latestVersion());
        assertEquals(0, ConfirmPartitionDrainRequestData.LOWEST_SUPPORTED_VERSION);
        assertEquals(0, ConfirmPartitionDrainRequestData.HIGHEST_SUPPORTED_VERSION);
        assertEquals(2, ApiKeys.CONFIRM_PARTITION_DRAIN.requestHeaderVersion((short) 0));
    }

    @Test
    void testFieldDefaults() {
        ConfirmPartitionDrainRequestData data = new ConfirmPartitionDrainRequestData();
        assertEquals(0, data.brokerId());
        assertEquals(-1L, data.brokerEpoch(), "BrokerEpoch must default to -1");
        assertTrue(data.topics().isEmpty());

        TopicData topic = new TopicData();
        assertEquals(Uuid.ZERO_UUID, topic.topicId());
        assertTrue(topic.partitions().isEmpty());

        PartitionData partition = new PartitionData();
        assertEquals(0, partition.partitionIndex());
        assertEquals(0, partition.leaderEpoch());
        assertEquals(0, partition.partitionEpoch());
        assertEquals(0L, partition.metadataOffset());
        assertEquals(-1L, partition.logEndOffset(), "LogEndOffset must default to -1: a confirmation, not a final offset");
    }

    @Test
    void testConfirmationWithoutLogEndOffsetRoundTrip() {
        Uuid topicId = Uuid.randomUuid();
        ConfirmPartitionDrainRequestData data = new ConfirmPartitionDrainRequestData().setBrokerId(1).setBrokerEpoch(2);
        data.topics().add(new TopicData().setTopicId(topicId).setPartitions(List.of(
            new PartitionData().setPartitionIndex(3).setLeaderEpoch(5).setPartitionEpoch(6).setMetadataOffset(101))));
        ConfirmPartitionDrainRequest request = new ConfirmPartitionDrainRequest.Builder(data).build((short) 0);

        ConfirmPartitionDrainRequest parsed = ConfirmPartitionDrainRequest.parse(request.serialize(), (short) 0);

        assertEquals(data, parsed.data());
        assertEquals(ApiKeys.CONFIRM_PARTITION_DRAIN, parsed.apiKey());
        assertEquals(1, parsed.data().brokerId());
        assertEquals(2L, parsed.data().brokerEpoch());
        PartitionData partition = parsed.data().topics().get(0).partitions().get(0);
        assertEquals(topicId, parsed.data().topics().get(0).topicId());
        assertEquals(3, partition.partitionIndex());
        assertEquals(5, partition.leaderEpoch());
        assertEquals(6, partition.partitionEpoch());
        assertEquals(101L, partition.metadataOffset());
        assertEquals(-1L, partition.logEndOffset());
    }

    @ParameterizedTest
    @ValueSource(longs = {0L, 1L, 4096L, Long.MAX_VALUE})
    void testFinalOffsetReportRoundTrip(long logEndOffset) {
        ConfirmPartitionDrainRequestData data = new ConfirmPartitionDrainRequestData().setBrokerId(7).setBrokerEpoch(99L);
        data.topics().add(new TopicData().setTopicId(Uuid.randomUuid()).setPartitions(List.of(
            new PartitionData().setPartitionIndex(4).setLeaderEpoch(8).setPartitionEpoch(12).setMetadataOffset(500L)
                .setLogEndOffset(logEndOffset))));
        ConfirmPartitionDrainRequest request = new ConfirmPartitionDrainRequest.Builder(data).build((short) 0);

        ConfirmPartitionDrainRequest parsed = ConfirmPartitionDrainRequest.parse(request.serialize(), (short) 0);

        assertEquals(data, parsed.data());
        assertEquals(logEndOffset, parsed.data().topics().get(0).partitions().get(0).logEndOffset());
    }

    @Test
    void testOneRequestCarriesConfirmationsAndFinalOffsets() {
        Uuid first = Uuid.randomUuid();
        Uuid second = Uuid.randomUuid();
        ConfirmPartitionDrainRequestData data = new ConfirmPartitionDrainRequestData().setBrokerId(1).setBrokerEpoch(2);
        data.topics().add(new TopicData().setTopicId(first).setPartitions(List.of(
            new PartitionData().setPartitionIndex(8).setLeaderEpoch(1).setPartitionEpoch(2).setMetadataOffset(10),
            new PartitionData().setPartitionIndex(9).setLeaderEpoch(1).setPartitionEpoch(3).setMetadataOffset(10).setLogEndOffset(0L))));
        data.topics().add(new TopicData().setTopicId(second).setPartitions(List.of(
            new PartitionData().setPartitionIndex(2).setLeaderEpoch(4).setPartitionEpoch(4).setMetadataOffset(11).setLogEndOffset(77L))));
        ConfirmPartitionDrainRequest request = new ConfirmPartitionDrainRequest.Builder(data).build((short) 0);

        ConfirmPartitionDrainRequestData parsed = ConfirmPartitionDrainRequest.parse(request.serialize(), (short) 0).data();

        assertEquals(data, parsed);
        List<Long> offsets = new ArrayList<>();
        parsed.topics().forEach(topic -> topic.partitions().forEach(partition -> offsets.add(partition.logEndOffset())));
        assertEquals(List.of(-1L, 0L, 77L), offsets);
        assertEquals(List.of(first, second), List.of(parsed.topics().get(0).topicId(), parsed.topics().get(1).topicId()));
    }

    @Test
    void testRequestWithoutPartitionsRoundTrips() {
        ConfirmPartitionDrainRequestData data = new ConfirmPartitionDrainRequestData().setBrokerId(1);
        ConfirmPartitionDrainRequest request = new ConfirmPartitionDrainRequest.Builder(data).build((short) 0);

        ConfirmPartitionDrainRequestData parsed = ConfirmPartitionDrainRequest.parse(request.serialize(), (short) 0).data();

        assertEquals(data, parsed);
        assertEquals(-1L, parsed.brokerEpoch());
    }

    @Test
    void testLargestRequestRoundTrips() {
        ConfirmPartitionDrainRequestData data = new ConfirmPartitionDrainRequestData().setBrokerId(1).setBrokerEpoch(2);
        List<PartitionData> partitions = new ArrayList<>();
        for (int i = 0; i < ConfirmPartitionDrainRequest.MAX_PARTITIONS_PER_REQUEST; i++) {
            partitions.add(new PartitionData().setPartitionIndex(i).setLeaderEpoch(i).setPartitionEpoch(i + 1)
                .setMetadataOffset(i * 10L).setLogEndOffset(i % 2 == 0 ? -1L : i));
        }
        data.topics().add(new TopicData().setTopicId(Uuid.randomUuid()).setPartitions(partitions));
        ConfirmPartitionDrainRequest request = new ConfirmPartitionDrainRequest.Builder(data).build((short) 0);

        assertEquals(2000, ConfirmPartitionDrainRequest.MAX_PARTITIONS_PER_REQUEST);
        assertEquals(data, ConfirmPartitionDrainRequest.parse(request.serialize(), (short) 0).data());
    }

    @Test
    void testParseRequestDispatchesToConfirmPartitionDrain() {
        ConfirmPartitionDrainRequestData data = new ConfirmPartitionDrainRequestData().setBrokerId(1).setBrokerEpoch(2);
        data.topics().add(new TopicData().setTopicId(Uuid.randomUuid()).setPartitions(List.of(
            new PartitionData().setPartitionIndex(3).setLogEndOffset(15L))));
        ByteBufferAccessor serialized = new ConfirmPartitionDrainRequest.Builder(data).build((short) 0).serialize();

        AbstractRequest parsed = AbstractRequest.parseRequest(ApiKeys.CONFIRM_PARTITION_DRAIN, (short) 0, serialized).request;

        assertEquals(ConfirmPartitionDrainRequest.class, parsed.getClass());
        assertEquals(data, parsed.data());
    }

    @Test
    void testJsonRoundTrip() {
        ConfirmPartitionDrainRequestData data = new ConfirmPartitionDrainRequestData().setBrokerId(1).setBrokerEpoch(2);
        data.topics().add(new TopicData().setTopicId(Uuid.randomUuid()).setPartitions(List.of(
            new PartitionData().setPartitionIndex(3).setLeaderEpoch(4).setPartitionEpoch(5).setMetadataOffset(6),
            new PartitionData().setPartitionIndex(4).setLeaderEpoch(4).setPartitionEpoch(5).setMetadataOffset(6).setLogEndOffset(9L))));

        assertEquals(data, ConfirmPartitionDrainRequestDataJsonConverter.read(
            ConfirmPartitionDrainRequestDataJsonConverter.write(data, (short) 0), (short) 0));
    }

    @Test
    void testBuilderDescribesTheRequest() {
        ConfirmPartitionDrainRequestData data = new ConfirmPartitionDrainRequestData().setBrokerId(13).setBrokerEpoch(2);
        ConfirmPartitionDrainRequest.Builder builder = new ConfirmPartitionDrainRequest.Builder(data);

        assertEquals(ApiKeys.CONFIRM_PARTITION_DRAIN, builder.apiKey());
        assertEquals(0, builder.oldestAllowedVersion());
        assertEquals(0, builder.latestAllowedVersion());
        assertEquals(data.toString(), builder.toString());
        assertTrue(builder.toString().contains("brokerId=13"));
    }

    @Test
    void testErrorResponseFailsTheWholeRequest() {
        ConfirmPartitionDrainRequestData data = new ConfirmPartitionDrainRequestData().setBrokerId(1).setBrokerEpoch(2);
        data.topics().add(new TopicData().setTopicId(Uuid.randomUuid()).setPartitions(List.of(
            new PartitionData().setPartitionIndex(3), new PartitionData().setPartitionIndex(4).setLogEndOffset(1L))));
        ConfirmPartitionDrainRequest request = new ConfirmPartitionDrainRequest.Builder(data).build((short) 0);

        ConfirmPartitionDrainResponse response = (ConfirmPartitionDrainResponse)
            request.getErrorResponse(7, Errors.NOT_CONTROLLER.exception());

        assertEquals(Errors.NOT_CONTROLLER.code(), response.data().errorCode());
        assertEquals(7, response.throttleTimeMs());
        // The broker does not act on individual partitions of a failed request, so none are listed.
        assertTrue(response.data().topics().isEmpty());
        assertEquals(Map.of(Errors.NOT_CONTROLLER, 1), response.errorCounts());
    }

    @ParameterizedTest
    @EnumSource(value = Errors.class, names = {"STALE_BROKER_EPOCH", "NOT_CONTROLLER", "CLUSTER_AUTHORIZATION_FAILED",
        "UNSUPPORTED_VERSION", "REQUEST_TIMED_OUT", "UNKNOWN_SERVER_ERROR"})
    void testErrorResponseForEveryRequestLevelError(Errors error) {
        ConfirmPartitionDrainRequest request = new ConfirmPartitionDrainRequest.Builder(
            new ConfirmPartitionDrainRequestData().setBrokerId(1).setBrokerEpoch(2)).build((short) 0);

        ConfirmPartitionDrainResponse response = (ConfirmPartitionDrainResponse) request.getErrorResponse(0, error.exception());

        assertEquals(error.code(), response.data().errorCode());
        assertEquals(Map.of(error, 1), response.errorCounts());
        assertEquals(response.data(), ConfirmPartitionDrainResponse.parse(response.serialize((short) 0), (short) 0).data());
    }

    @Test
    void testUnsupportedVersionIsRejected() {
        ConfirmPartitionDrainRequestData data = new ConfirmPartitionDrainRequestData().setBrokerId(1);

        assertThrows(UnsupportedVersionException.class,
            () -> new ConfirmPartitionDrainRequest.Builder(data).build((short) 1).serialize());
    }
}
