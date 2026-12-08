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

import org.apache.kafka.clients.NodeApiVersions;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionDrainState;
import org.apache.kafka.common.TopicCollection;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.DescribeClusterResponseData;
import org.apache.kafka.common.message.DescribeTopicPartitionsResponseData;
import org.apache.kafka.common.message.DescribeTopicPartitionsResponseData.DescribeTopicPartitionsResponsePartition;
import org.apache.kafka.common.message.DescribeTopicPartitionsResponseData.DescribeTopicPartitionsResponseTopic;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.requests.DescribeClusterResponse;
import org.apache.kafka.common.requests.DescribeTopicPartitionsRequest;
import org.apache.kafka.common.requests.DescribeTopicPartitionsResponse;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.RequestTestUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests of the drain state that {@link Admin#describeTopics(java.util.Collection)} reports for each partition.
 */
class KafkaAdminClientDrainingTest {
    private static final Node BROKER = new Node(0, "localhost", 9092);
    private static final String TOPIC = "draining-topic";
    private static final String OTHER_TOPIC = "other-topic";
    private static final Uuid TOPIC_ID = Uuid.randomUuid();
    private static final Uuid OTHER_TOPIC_ID = Uuid.randomUuid();
    private static final Cluster CLUSTER = new Cluster("cluster", List.of(BROKER), List.of(), Set.of(), Set.of(), BROKER);

    @ParameterizedTest
    @CsvSource({
        "1, WRITE_GRACE",
        "2, WRITES_FENCED",
        "3, CONFIRMED",
        "4, SEALED",
        "5, READY_FOR_REMOVAL"
    })
    void testDescribeReportsEveryStepOfADrain(byte drainStateId, PartitionDrainState expected) throws Exception {
        try (AdminClientUnitTestEnv env = new AdminClientUnitTestEnv(CLUSTER)) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            prepareDescribeCluster(env);
            env.kafkaClient().prepareResponse(new DescribeTopicPartitionsResponse(describePage(TOPIC, TOPIC_ID,
                partition(0),
                partition(1).setDrainState(drainStateId).setDrainWriteFenceMs(1000L).setDrainDeadlineMs(5000L))));

            TopicDescription description = describeByName(env, TOPIC);

            assertEquals(2, description.partitions().size());
            assertActive(description.partitions().get(0));
            TopicPartitionInfo draining = description.partitions().get(1);
            assertTrue(draining.isDraining());
            assertEquals(expected, draining.drainState());
            assertEquals(OptionalLong.of(1000L), draining.drainWriteFenceMs());
            assertEquals(OptionalLong.of(5000L), draining.drainDeadlineMs());
        }
    }

    @Test
    void testDescribeReportsAnActivePartitionAsNotDraining() throws Exception {
        try (AdminClientUnitTestEnv env = new AdminClientUnitTestEnv(CLUSTER)) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            prepareDescribeCluster(env);
            // A v1 broker sends DrainState 0 and -1 for both times.
            env.kafkaClient().prepareResponse(new DescribeTopicPartitionsResponse(describePage(TOPIC, TOPIC_ID,
                partition(0).setDrainState((byte) 0).setDrainWriteFenceMs(-1L).setDrainDeadlineMs(-1L))));

            TopicDescription description = describeByName(env, TOPIC);

            assertActive(description.partitions().get(0));
            assertEquals(new TopicPartitionInfo(0, BROKER, List.of(BROKER), List.of(BROKER), List.of(), List.of()),
                description.partitions().get(0), "An active partition must equal a description built without drain state");
        }
    }

    @ParameterizedTest
    @ValueSource(bytes = {6, 7, 100, Byte.MAX_VALUE, -1, Byte.MIN_VALUE})
    void testDescribeReportsAnUnknownStepAsUnknown(byte drainStateId) throws Exception {
        try (AdminClientUnitTestEnv env = new AdminClientUnitTestEnv(CLUSTER)) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            prepareDescribeCluster(env);
            env.kafkaClient().prepareResponse(new DescribeTopicPartitionsResponse(describePage(TOPIC, TOPIC_ID,
                partition(0).setDrainState(drainStateId).setDrainWriteFenceMs(11L).setDrainDeadlineMs(22L))));

            TopicPartitionInfo partition = describeByName(env, TOPIC).partitions().get(0);

            // A step that a newer broker added is still a drain, and its times are still valid.
            assertTrue(partition.isDraining());
            assertEquals(PartitionDrainState.UNKNOWN, partition.drainState());
            assertEquals(OptionalLong.of(11L), partition.drainWriteFenceMs());
            assertEquals(OptionalLong.of(22L), partition.drainDeadlineMs());
        }
    }

    @ParameterizedTest
    @CsvSource({"-1, -1", "-1, 77", "77, -1", "0, 0", "9223372036854775807, 9223372036854775807"})
    void testDescribeMapsTheTimeSentinelToEmpty(long writeFenceMs, long deadlineMs) throws Exception {
        try (AdminClientUnitTestEnv env = new AdminClientUnitTestEnv(CLUSTER)) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            prepareDescribeCluster(env);
            env.kafkaClient().prepareResponse(new DescribeTopicPartitionsResponse(describePage(TOPIC, TOPIC_ID,
                partition(0).setDrainState((byte) 2).setDrainWriteFenceMs(writeFenceMs).setDrainDeadlineMs(deadlineMs))));

            TopicPartitionInfo partition = describeByName(env, TOPIC).partitions().get(0);

            assertEquals(PartitionDrainState.WRITES_FENCED, partition.drainState());
            assertEquals(writeFenceMs < 0 ? OptionalLong.empty() : OptionalLong.of(writeFenceMs), partition.drainWriteFenceMs());
            assertEquals(deadlineMs < 0 ? OptionalLong.empty() : OptionalLong.of(deadlineMs), partition.drainDeadlineMs());
        }
    }

    @Test
    void testDescribeReportsATailWhosePartitionsAreAtDifferentSteps() throws Exception {
        try (AdminClientUnitTestEnv env = new AdminClientUnitTestEnv(CLUSTER)) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            prepareDescribeCluster(env);
            env.kafkaClient().prepareResponse(new DescribeTopicPartitionsResponse(describePage(TOPIC, TOPIC_ID,
                partition(0),
                partition(1).setDrainState((byte) 1).setDrainWriteFenceMs(600L).setDrainDeadlineMs(4200L),
                partition(2).setDrainState((byte) 2).setDrainWriteFenceMs(500L).setDrainDeadlineMs(4100L),
                partition(3).setDrainState((byte) 3).setDrainWriteFenceMs(400L).setDrainDeadlineMs(4000L),
                partition(4).setDrainState((byte) 4).setDrainWriteFenceMs(300L).setDrainDeadlineMs(3900L),
                partition(5).setDrainState((byte) 5).setDrainWriteFenceMs(200L).setDrainDeadlineMs(3800L))));

            List<TopicPartitionInfo> partitions = describeByName(env, TOPIC).partitions();

            assertEquals(Arrays.asList(PartitionDrainState.NOT_DRAINING, PartitionDrainState.WRITE_GRACE,
                    PartitionDrainState.WRITES_FENCED, PartitionDrainState.CONFIRMED, PartitionDrainState.SEALED,
                    PartitionDrainState.READY_FOR_REMOVAL),
                partitions.stream().map(TopicPartitionInfo::drainState).collect(Collectors.toList()));
            assertEquals(Arrays.asList(OptionalLong.empty(), OptionalLong.of(600L), OptionalLong.of(500L),
                    OptionalLong.of(400L), OptionalLong.of(300L), OptionalLong.of(200L)),
                partitions.stream().map(TopicPartitionInfo::drainWriteFenceMs).collect(Collectors.toList()));
            assertEquals(Arrays.asList(OptionalLong.empty(), OptionalLong.of(4200L), OptionalLong.of(4100L),
                    OptionalLong.of(4000L), OptionalLong.of(3900L), OptionalLong.of(3800L)),
                partitions.stream().map(TopicPartitionInfo::drainDeadlineMs).collect(Collectors.toList()));
            assertEquals(1, partitions.stream().filter(partition -> !partition.isDraining()).count());
        }
    }

    @Test
    void testPaginatedDescribePreservesDrainStateAndTimes() throws Exception {
        try (AdminClientUnitTestEnv env = new AdminClientUnitTestEnv(CLUSTER)) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            prepareDescribeCluster(env);
            env.kafkaClient().prepareResponse(new DescribeTopicPartitionsResponse(
                describePage(TOPIC, TOPIC_ID, partition(0),
                    partition(1).setDrainState((byte) 1).setDrainWriteFenceMs(900L).setDrainDeadlineMs(9000L))
                    .setNextCursor(new DescribeTopicPartitionsResponseData.Cursor().setTopicName(TOPIC).setPartitionIndex(2))));
            env.kafkaClient().prepareResponse(request -> {
                DescribeTopicPartitionsRequest describe = (DescribeTopicPartitionsRequest) request;
                return describe.data().cursor() != null && describe.data().cursor().partitionIndex() == 2;
            }, new DescribeTopicPartitionsResponse(describePage(TOPIC, TOPIC_ID,
                partition(2).setDrainState((byte) 4).setDrainWriteFenceMs(800L).setDrainDeadlineMs(12345L))
                .setNextCursor(new DescribeTopicPartitionsResponseData.Cursor().setTopicName(TOPIC).setPartitionIndex(3))));
            env.kafkaClient().prepareResponse(request -> {
                DescribeTopicPartitionsRequest describe = (DescribeTopicPartitionsRequest) request;
                return describe.data().cursor() != null && describe.data().cursor().partitionIndex() == 3;
            }, new DescribeTopicPartitionsResponse(describePage(TOPIC, TOPIC_ID,
                partition(3).setDrainState((byte) 5).setDrainWriteFenceMs(700L).setDrainDeadlineMs(-1L))));

            TopicDescription description = describeByName(env, TOPIC);

            assertEquals(TOPIC_ID, description.topicId());
            assertEquals(4, description.partitions().size());
            assertActive(description.partitions().get(0));
            assertDrain(description.partitions().get(1), PartitionDrainState.WRITE_GRACE, OptionalLong.of(900L), OptionalLong.of(9000L));
            assertDrain(description.partitions().get(2), PartitionDrainState.SEALED, OptionalLong.of(800L), OptionalLong.of(12345L));
            assertDrain(description.partitions().get(3), PartitionDrainState.READY_FOR_REMOVAL, OptionalLong.of(700L), OptionalLong.empty());
        }
    }

    @Test
    void testDescribeOfSeveralTopicsKeepsTheDrainStateOfEach() throws Exception {
        try (AdminClientUnitTestEnv env = new AdminClientUnitTestEnv(CLUSTER)) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            prepareDescribeCluster(env);
            DescribeTopicPartitionsResponseData data = describePage(TOPIC, TOPIC_ID, partition(0),
                partition(1).setDrainState((byte) 3).setDrainWriteFenceMs(10L).setDrainDeadlineMs(20L));
            data.topics().add(new DescribeTopicPartitionsResponseTopic().setName(OTHER_TOPIC).setTopicId(OTHER_TOPIC_ID)
                .setPartitions(List.of(partition(0), partition(1))));
            env.kafkaClient().prepareResponse(new DescribeTopicPartitionsResponse(data));

            Map<String, TopicDescription> descriptions = env.adminClient().describeTopics(List.of(TOPIC, OTHER_TOPIC))
                .allTopicNames().get(30, TimeUnit.SECONDS);

            assertDrain(descriptions.get(TOPIC).partitions().get(1), PartitionDrainState.CONFIRMED,
                OptionalLong.of(10L), OptionalLong.of(20L));
            assertActive(descriptions.get(TOPIC).partitions().get(0));
            descriptions.get(OTHER_TOPIC).partitions().forEach(KafkaAdminClientDrainingTest::assertActive);
        }
    }

    @Test
    void testDescribeThroughVersionZeroReportsNotDrainingWithUnknownTimes() throws Exception {
        try (AdminClientUnitTestEnv env = new AdminClientUnitTestEnv(CLUSTER)) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create(ApiKeys.DESCRIBE_TOPIC_PARTITIONS.id, (short) 0, (short) 0));
            prepareDescribeCluster(env);
            // What a broker would send if it knew the drain: version 0 has no field to carry it.
            DescribeTopicPartitionsResponseData data = describePage(TOPIC, TOPIC_ID, partition(0),
                partition(1).setDrainState((byte) 2).setDrainWriteFenceMs(100L).setDrainDeadlineMs(200L));
            List<Short> versions = new ArrayList<>();
            env.kafkaClient().prepareResponse(request -> {
                versions.add(request.version());
                return request instanceof DescribeTopicPartitionsRequest;
            }, DescribeTopicPartitionsResponse.parse(MessageUtil.toByteBufferAccessor(data, (short) 0), (short) 0));

            TopicDescription description = describeByName(env, TOPIC);

            assertEquals(List.of((short) 0), versions);
            assertEquals(2, description.partitions().size());
            description.partitions().forEach(KafkaAdminClientDrainingTest::assertActive);
        }
    }

    @Test
    void testDescribeThroughVersionOneRoundTripKeepsTheDrainFields() throws Exception {
        try (AdminClientUnitTestEnv env = new AdminClientUnitTestEnv(CLUSTER)) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            prepareDescribeCluster(env);
            DescribeTopicPartitionsResponseData data = describePage(TOPIC, TOPIC_ID, partition(0),
                partition(1).setDrainState((byte) 2).setDrainWriteFenceMs(100L).setDrainDeadlineMs(200L));
            List<Short> versions = new ArrayList<>();
            env.kafkaClient().prepareResponse(request -> {
                versions.add(request.version());
                return request instanceof DescribeTopicPartitionsRequest;
            }, DescribeTopicPartitionsResponse.parse(MessageUtil.toByteBufferAccessor(data, (short) 1), (short) 1));

            TopicDescription description = describeByName(env, TOPIC);

            assertEquals(List.of((short) 1), versions);
            assertActive(description.partitions().get(0));
            assertDrain(description.partitions().get(1), PartitionDrainState.WRITES_FENCED,
                OptionalLong.of(100L), OptionalLong.of(200L));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDescribeByIdReportsUnknownStepWithUnknownTimes(boolean draining) throws Exception {
        try (AdminClientUnitTestEnv env = new AdminClientUnitTestEnv(CLUSTER)) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(request -> request instanceof MetadataRequest, metadataResponse(draining));
            TopicDescription description = env.adminClient().describeTopics(TopicCollection.ofTopicIds(List.of(TOPIC_ID)))
                .allTopicIds().get(30, TimeUnit.SECONDS).get(TOPIC_ID);
            assertMetadataDescription(description, draining);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testMetadataFallbackReportsUnknownStepWithUnknownTimes(boolean draining) throws Exception {
        try (AdminClientUnitTestEnv env = new AdminClientUnitTestEnv(CLUSTER)) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            prepareDescribeCluster(env);
            env.kafkaClient().prepareUnsupportedVersionResponse(request -> request instanceof DescribeTopicPartitionsRequest);
            env.kafkaClient().prepareResponse(request -> request instanceof MetadataRequest, metadataResponse(draining));
            TopicDescription description = describeByName(env, TOPIC);
            assertMetadataDescription(description, draining);
        }
    }

    @ParameterizedTest
    @ValueSource(shorts = {9, 12, 13})
    void testMetadataFallbackBelowVersionFourteenReportsNotDraining(short version) throws Exception {
        try (AdminClientUnitTestEnv env = new AdminClientUnitTestEnv(CLUSTER)) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create(ApiKeys.METADATA.id, (short) 0, version));
            prepareDescribeCluster(env);
            env.kafkaClient().prepareUnsupportedVersionResponse(request -> request instanceof DescribeTopicPartitionsRequest);
            MetadataResponse response = metadataResponse(true);
            // The flag does not exist before version 14, so the broker cannot report the drain.
            env.kafkaClient().prepareResponse(request -> request instanceof MetadataRequest && request.version() == version,
                MetadataResponse.parse(MessageUtil.toByteBufferAccessor(response.data(), version), version));

            TopicDescription description = describeByName(env, TOPIC);

            assertEquals(2, description.partitions().size());
            description.partitions().forEach(partition -> {
                assertFalse(partition.isDraining());
                assertEquals(PartitionDrainState.NOT_DRAINING, partition.drainState());
                assertEquals(OptionalLong.empty(), partition.drainWriteFenceMs());
                assertEquals(OptionalLong.empty(), partition.drainDeadlineMs());
            });
        }
    }

    @Test
    void testMetadataFallbackAtVersionFourteenRoundTripKeepsTheFlag() throws Exception {
        try (AdminClientUnitTestEnv env = new AdminClientUnitTestEnv(CLUSTER)) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            prepareDescribeCluster(env);
            env.kafkaClient().prepareUnsupportedVersionResponse(request -> request instanceof DescribeTopicPartitionsRequest);
            MetadataResponse response = metadataResponse(true);
            env.kafkaClient().prepareResponse(request -> request instanceof MetadataRequest && request.version() >= 14,
                MetadataResponse.parse(MessageUtil.toByteBufferAccessor(response.data(), (short) 14), (short) 14));

            assertMetadataDescription(describeByName(env, TOPIC), true);
        }
    }

    private static TopicDescription describeByName(AdminClientUnitTestEnv env, String topic) throws Exception {
        return env.adminClient().describeTopics(List.of(topic)).allTopicNames().get(30, TimeUnit.SECONDS).get(topic);
    }

    private static void assertActive(TopicPartitionInfo partition) {
        assertFalse(partition.isDraining());
        assertEquals(PartitionDrainState.NOT_DRAINING, partition.drainState());
        assertEquals(OptionalLong.empty(), partition.drainWriteFenceMs());
        assertEquals(OptionalLong.empty(), partition.drainDeadlineMs());
    }

    private static void assertDrain(TopicPartitionInfo partition, PartitionDrainState state,
                                    OptionalLong writeFenceMs, OptionalLong deadlineMs) {
        assertTrue(partition.isDraining());
        assertEquals(state, partition.drainState());
        assertEquals(writeFenceMs, partition.drainWriteFenceMs());
        assertEquals(deadlineMs, partition.drainDeadlineMs());
    }

    private static void assertMetadataDescription(TopicDescription description, boolean draining) {
        assertEquals(TOPIC_ID, description.topicId());
        assertEquals(List.of(0, 1), description.partitions().stream().map(TopicPartitionInfo::partition).collect(Collectors.toList()));
        assertActive(description.partitions().get(0));
        assertEquals(BROKER, description.partitions().get(0).leader());
        TopicPartitionInfo partition = description.partitions().get(1);
        assertEquals(draining, partition.isDraining());
        // The Metadata API only has a flag: the step and both times are unknown.
        assertEquals(draining ? PartitionDrainState.UNKNOWN : PartitionDrainState.NOT_DRAINING, partition.drainState());
        assertEquals(OptionalLong.empty(), partition.drainWriteFenceMs());
        assertEquals(OptionalLong.empty(), partition.drainDeadlineMs());
        assertNull(partition.leader());
        assertNull(partition.elr());
        assertNull(partition.lastKnownElr());
        assertEquals(List.of(BROKER), partition.replicas());
    }

    private static DescribeTopicPartitionsResponsePartition partition(int partitionIndex) {
        return new DescribeTopicPartitionsResponsePartition().setPartitionIndex(partitionIndex)
            .setLeaderId(BROKER.id()).setReplicaNodes(List.of(BROKER.id())).setIsrNodes(List.of(BROKER.id()))
            .setEligibleLeaderReplicas(List.of()).setLastKnownElr(List.of());
    }

    private static DescribeTopicPartitionsResponseData describePage(String topic, Uuid topicId,
                                                                   DescribeTopicPartitionsResponsePartition... partitions) {
        DescribeTopicPartitionsResponseData data = new DescribeTopicPartitionsResponseData();
        data.topics().add(new DescribeTopicPartitionsResponseTopic().setName(topic)
            .setTopicId(topicId).setPartitions(Arrays.asList(partitions)));
        return data;
    }

    private static MetadataResponse metadataResponse(boolean draining) {
        return RequestTestUtils.metadataResponse(CLUSTER.nodes(), "cluster", BROKER.id(), List.of(
            new MetadataResponse.TopicMetadata(Errors.NONE, TOPIC, TOPIC_ID, false, List.of(
                new MetadataResponse.PartitionMetadata(Errors.NONE, new TopicPartition(TOPIC, 1), Optional.empty(),
                    Optional.of(0), List.of(0), List.of(0), List.of(), draining),
                new MetadataResponse.PartitionMetadata(Errors.NONE, new TopicPartition(TOPIC, 0), Optional.of(0),
                    Optional.of(0), List.of(0), List.of(0), List.of())), MetadataResponse.AUTHORIZED_OPERATIONS_OMITTED)));
    }

    private static void prepareDescribeCluster(AdminClientUnitTestEnv env) {
        env.kafkaClient().prepareResponse(new DescribeClusterResponse(new DescribeClusterResponseData()
            .setClusterId("cluster").setControllerId(BROKER.id()).setBrokers(new DescribeClusterResponseData.DescribeClusterBrokerCollection(
                List.of(new DescribeClusterResponseData.DescribeClusterBroker().setBrokerId(BROKER.id())
                    .setHost(BROKER.host()).setPort(BROKER.port())).iterator()))));
    }
}
