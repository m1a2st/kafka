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

import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionDrainState;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.DescribeTopicPartitionsRequestData;
import org.apache.kafka.common.message.DescribeTopicPartitionsResponseData;
import org.apache.kafka.common.message.DescribeTopicPartitionsResponseData.DescribeTopicPartitionsResponsePartition;
import org.apache.kafka.common.message.DescribeTopicPartitionsResponseData.DescribeTopicPartitionsResponseTopic;
import org.apache.kafka.common.message.DescribeTopicPartitionsResponseDataJsonConverter;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.MessageUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DescribeTopicPartitionsResponseTest {
    private static final Node LEADER = new Node(0, "localhost", 9092);
    private static final Node FOLLOWER = new Node(1, "localhost", 9093);

    @Test
    void testVersionOneAddsTheDrainFields() {
        assertEquals(0, ApiKeys.DESCRIBE_TOPIC_PARTITIONS.oldestVersion());
        assertEquals(1, ApiKeys.DESCRIBE_TOPIC_PARTITIONS.latestVersion());
        assertEquals(0, DescribeTopicPartitionsResponseData.LOWEST_SUPPORTED_VERSION);
        assertEquals(1, DescribeTopicPartitionsResponseData.HIGHEST_SUPPORTED_VERSION);
        assertEquals(0, DescribeTopicPartitionsRequestData.LOWEST_SUPPORTED_VERSION);
        assertEquals(1, DescribeTopicPartitionsRequestData.HIGHEST_SUPPORTED_VERSION);
    }

    @Test
    void testDrainFieldDefaults() {
        DescribeTopicPartitionsResponsePartition partition = new DescribeTopicPartitionsResponsePartition();

        assertEquals(0, partition.drainState());
        assertEquals(-1L, partition.drainWriteFenceMs());
        assertEquals(-1L, partition.drainDeadlineMs());
    }

    @ParameterizedTest
    @CsvSource({
        "0, NOT_DRAINING",
        "1, WRITE_GRACE",
        "2, WRITES_FENCED",
        "3, CONFIRMED",
        "4, SEALED",
        "5, READY_FOR_REMOVAL",
        "6, UNKNOWN",
        "-1, UNKNOWN",
        "127, UNKNOWN"
    })
    void testConversionMapsTheDrainState(byte drainStateId, PartitionDrainState expected) {
        TopicPartitionInfo info = DescribeTopicPartitionsResponse.partitionToTopicPartitionInfo(
            partition(1).setDrainState(drainStateId).setDrainWriteFenceMs(1000L).setDrainDeadlineMs(123456789L),
            Map.of(0, LEADER));

        assertEquals(expected, info.drainState());
        assertEquals(expected != PartitionDrainState.NOT_DRAINING, info.isDraining());
        assertEquals(OptionalLong.of(1000L), info.drainWriteFenceMs());
        assertEquals(OptionalLong.of(123456789L), info.drainDeadlineMs());
    }

    @Test
    void testConversionDefaultsRemainActive() {
        TopicPartitionInfo info = DescribeTopicPartitionsResponse.partitionToTopicPartitionInfo(partition(1), Map.of(0, LEADER));

        assertFalse(info.isDraining());
        assertEquals(PartitionDrainState.NOT_DRAINING, info.drainState());
        assertEquals(OptionalLong.empty(), info.drainWriteFenceMs());
        assertEquals(OptionalLong.empty(), info.drainDeadlineMs());
        assertEquals(new TopicPartitionInfo(1, LEADER, List.of(LEADER), List.of(LEADER), List.of(), List.of()), info);
    }

    @Test
    void testConversionKeepsEachTimeSeparately() {
        TopicPartitionInfo fenceOnly = DescribeTopicPartitionsResponse.partitionToTopicPartitionInfo(
            partition(1).setDrainState((byte) 1).setDrainWriteFenceMs(5L), Map.of(0, LEADER));
        TopicPartitionInfo deadlineOnly = DescribeTopicPartitionsResponse.partitionToTopicPartitionInfo(
            partition(1).setDrainState((byte) 1).setDrainDeadlineMs(6L), Map.of(0, LEADER));

        assertEquals(OptionalLong.of(5L), fenceOnly.drainWriteFenceMs());
        assertEquals(OptionalLong.empty(), fenceOnly.drainDeadlineMs());
        assertEquals(OptionalLong.empty(), deadlineOnly.drainWriteFenceMs());
        assertEquals(OptionalLong.of(6L), deadlineOnly.drainDeadlineMs());
    }

    @Test
    void testConversionOfALeaderlessDrainingPartition() {
        // A fenced partition without a leader stays in WRITES_FENCED: no leader can confirm it.
        TopicPartitionInfo info = DescribeTopicPartitionsResponse.partitionToTopicPartitionInfo(
            partition(2).setLeaderId(-1).setIsrNodes(List.of()).setEligibleLeaderReplicas(List.of(0))
                .setLastKnownElr(List.of(1)).setReplicaNodes(List.of(0, 1))
                .setDrainState((byte) 2).setDrainWriteFenceMs(10L).setDrainDeadlineMs(20L),
            Map.of(0, LEADER, 1, FOLLOWER));

        assertNull(info.leader());
        assertEquals(List.of(LEADER, FOLLOWER), info.replicas());
        assertTrue(info.isr().isEmpty());
        assertEquals(List.of(LEADER), info.elr());
        assertEquals(List.of(FOLLOWER), info.lastKnownElr());
        assertEquals(PartitionDrainState.WRITES_FENCED, info.drainState());
    }

    @Test
    void testConversionWithAnUnknownNodeKeepsTheDrainState() {
        TopicPartitionInfo info = DescribeTopicPartitionsResponse.partitionToTopicPartitionInfo(
            partition(0).setReplicaNodes(List.of(0, 9)).setDrainState((byte) 4), Map.of(0, LEADER));

        assertEquals(List.of(LEADER, new Node(9, "", -1)), info.replicas());
        assertEquals(PartitionDrainState.SEALED, info.drainState());
    }

    @ParameterizedTest
    @ValueSource(bytes = {0, 1, 2, 3, 4, 5})
    void testVersionOneRoundTripKeepsTheDrainFields(byte drainStateId) {
        DescribeTopicPartitionsResponseData data = response(
            partition(0),
            partition(1).setDrainState(drainStateId).setDrainWriteFenceMs(drainStateId == 0 ? -1L : 111L)
                .setDrainDeadlineMs(drainStateId == 0 ? -1L : 222L));

        DescribeTopicPartitionsResponse parsed = DescribeTopicPartitionsResponse.parse(
            MessageUtil.toByteBufferAccessor(data, (short) 1), (short) 1);

        assertEquals(data, parsed.data());
        DescribeTopicPartitionsResponsePartition partition = parsed.data().topics().find("orders").partitions().get(1);
        assertEquals(drainStateId, partition.drainState());
        assertEquals(drainStateId == 0 ? -1L : 111L, partition.drainWriteFenceMs());
        assertEquals(drainStateId == 0 ? -1L : 222L, partition.drainDeadlineMs());
        // The first partition was written with the defaults.
        assertEquals(0, parsed.data().topics().find("orders").partitions().get(0).drainState());
    }

    @Test
    void testVersionZeroDropsTheDrainFieldsWithoutFailing() {
        // The fields are ignorable: a broker that answers a v0 request for a draining partition omits them.
        DescribeTopicPartitionsResponseData data = response(
            partition(0),
            partition(1).setDrainState((byte) 3).setDrainWriteFenceMs(111L).setDrainDeadlineMs(222L));

        DescribeTopicPartitionsResponse parsed = DescribeTopicPartitionsResponse.parse(
            MessageUtil.toByteBufferAccessor(data, (short) 0), (short) 0);

        for (DescribeTopicPartitionsResponsePartition partition : parsed.data().topics().find("orders").partitions()) {
            assertEquals(0, partition.drainState());
            assertEquals(-1L, partition.drainWriteFenceMs());
            assertEquals(-1L, partition.drainDeadlineMs());
            TopicPartitionInfo info = DescribeTopicPartitionsResponse.partitionToTopicPartitionInfo(partition, Map.of(0, LEADER));
            assertFalse(info.isDraining());
            assertEquals(OptionalLong.empty(), info.drainWriteFenceMs());
            assertEquals(OptionalLong.empty(), info.drainDeadlineMs());
        }
        assertEquals(2, parsed.data().topics().find("orders").partitions().size());
    }

    @Test
    void testVersionZeroAndOneAgreeOnEverythingElse() {
        DescribeTopicPartitionsResponseData data = response(partition(0).setLeaderEpoch(7).setOfflineReplicas(List.of(2)));
        data.setThrottleTimeMs(9).setNextCursor(new DescribeTopicPartitionsResponseData.Cursor()
            .setTopicName("orders").setPartitionIndex(1));

        DescribeTopicPartitionsResponseData v0 = DescribeTopicPartitionsResponse.parse(
            MessageUtil.toByteBufferAccessor(data, (short) 0), (short) 0).data();
        DescribeTopicPartitionsResponseData v1 = DescribeTopicPartitionsResponse.parse(
            MessageUtil.toByteBufferAccessor(data, (short) 1), (short) 1).data();

        assertEquals(data, v0);
        assertEquals(data, v1);
    }

    @Test
    void testRequestHasNoNewFieldInVersionOne() {
        DescribeTopicPartitionsRequestData data = new DescribeTopicPartitionsRequestData()
            .setResponsePartitionLimit(100)
            .setTopics(List.of(new DescribeTopicPartitionsRequestData.TopicRequest().setName("orders")))
            .setCursor(new DescribeTopicPartitionsRequestData.Cursor().setTopicName("orders").setPartitionIndex(3));

        for (short version : ApiKeys.DESCRIBE_TOPIC_PARTITIONS.allVersions()) {
            DescribeTopicPartitionsRequest request = new DescribeTopicPartitionsRequest.Builder(data).build(version);
            assertEquals(data, DescribeTopicPartitionsRequest.parse(request.serialize(), version).data());
        }
        assertEquals(
            MessageUtil.toByteBufferAccessor(data, (short) 0).buffer(),
            MessageUtil.toByteBufferAccessor(data, (short) 1).buffer(),
            "Version 1 of the request must have the same wire format as version 0");
    }

    @Test
    void testJsonContainsTheDrainFieldsFromVersionOne() {
        DescribeTopicPartitionsResponseData data = response(
            partition(1).setDrainState((byte) 4).setDrainWriteFenceMs(111L).setDrainDeadlineMs(222L));

        String v1 = DescribeTopicPartitionsResponseDataJsonConverter.write(data, (short) 1).toString();
        String v0 = DescribeTopicPartitionsResponseDataJsonConverter.write(data, (short) 0).toString();

        assertTrue(v1.contains("\"drainState\":4"), v1);
        assertTrue(v1.contains("\"drainWriteFenceMs\":111"), v1);
        assertTrue(v1.contains("\"drainDeadlineMs\":222"), v1);
        assertFalse(v0.contains("drain"), v0);
        assertEquals(data, DescribeTopicPartitionsResponseDataJsonConverter.read(
            DescribeTopicPartitionsResponseDataJsonConverter.write(data, (short) 1), (short) 1));
    }

    @Test
    void testErrorCountsAreUnaffectedByTheDrainState() {
        DescribeTopicPartitionsResponseData data = response(
            partition(0), partition(1).setDrainState((byte) 5).setDrainWriteFenceMs(1L).setDrainDeadlineMs(2L));

        // Two partitions and their topic, all without an error: a drain is not an error.
        assertEquals(Map.of(Errors.NONE, 3), new DescribeTopicPartitionsResponse(data).errorCounts());
    }

    private static DescribeTopicPartitionsResponsePartition partition(int partitionIndex) {
        return new DescribeTopicPartitionsResponsePartition().setPartitionIndex(partitionIndex).setLeaderId(0)
            .setReplicaNodes(List.of(0)).setIsrNodes(List.of(0))
            .setEligibleLeaderReplicas(List.of()).setLastKnownElr(List.of());
    }

    private static DescribeTopicPartitionsResponseData response(DescribeTopicPartitionsResponsePartition... partitions) {
        DescribeTopicPartitionsResponseData data = new DescribeTopicPartitionsResponseData();
        data.topics().add(new DescribeTopicPartitionsResponseTopic().setName("orders").setTopicId(Uuid.randomUuid())
            .setPartitions(List.of(partitions)));
        return data;
    }
}
