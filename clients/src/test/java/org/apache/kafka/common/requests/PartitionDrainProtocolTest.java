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
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.InvalidMetadataException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.message.ApiMessageType;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.message.MetadataResponseData.MetadataResponsePartition;
import org.apache.kafka.common.message.MetadataResponseDataJsonConverter;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.MessageUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Protocol-level properties of partition deletion that are not specific to one request class: the API keys, the
 * error codes that the design uses, and the IsDraining flag of the Metadata response.
 */
class PartitionDrainProtocolTest {
    private static final String TOPIC = "orders";
    private static final Uuid TOPIC_ID = Uuid.randomUuid();
    private static final Node BROKER = new Node(0, "localhost", 9092);

    @Test
    void testApiKeyIds() {
        assertEquals(95, ApiKeys.DELETE_PARTITIONS.id);
        assertEquals(96, ApiKeys.CONFIRM_PARTITION_DRAIN.id);
        assertEquals(ApiKeys.DELETE_PARTITIONS, ApiKeys.forId(95));
        assertEquals(ApiKeys.CONFIRM_PARTITION_DRAIN, ApiKeys.forId(96));
        assertEquals("DeletePartitions", ApiKeys.DELETE_PARTITIONS.name);
        assertEquals("ConfirmPartitionDrain", ApiKeys.CONFIRM_PARTITION_DRAIN.name);
        assertEquals(ApiMessageType.DELETE_PARTITIONS, ApiKeys.DELETE_PARTITIONS.messageType);
        assertEquals(ApiMessageType.CONFIRM_PARTITION_DRAIN, ApiKeys.CONFIRM_PARTITION_DRAIN.messageType);
    }

    @Test
    void testDeletePartitionsIsAForwardedClientApi() {
        assertFalse(ApiKeys.DELETE_PARTITIONS.clusterAction);
        assertTrue(ApiKeys.DELETE_PARTITIONS.forwardable);
        // A forwarded request is kept in memory until the controller answers.
        assertTrue(ApiKeys.DELETE_PARTITIONS.requiresDelayedAllocation);
        assertEquals(EnumSet.of(ApiMessageType.ListenerType.BROKER, ApiMessageType.ListenerType.CONTROLLER),
            ApiKeys.DELETE_PARTITIONS.messageType.listeners());
        assertTrue(ApiKeys.DELETE_PARTITIONS.inScope(ApiMessageType.ListenerType.BROKER));
        assertTrue(ApiKeys.DELETE_PARTITIONS.inScope(ApiMessageType.ListenerType.CONTROLLER));
        assertTrue(ApiKeys.brokerApis().contains(ApiKeys.DELETE_PARTITIONS));
        assertTrue(ApiKeys.controllerApis().contains(ApiKeys.DELETE_PARTITIONS));
        assertTrue(ApiKeys.clientApis().contains(ApiKeys.DELETE_PARTITIONS));
    }

    @Test
    void testDeletePartitionsIsAdvertisedLikeCreatePartitions() {
        // The two partition count mutations are forwarded the same way and reach the same listeners.
        assertEquals(ApiKeys.CREATE_PARTITIONS.forwardable, ApiKeys.DELETE_PARTITIONS.forwardable);
        assertEquals(ApiKeys.CREATE_PARTITIONS.clusterAction, ApiKeys.DELETE_PARTITIONS.clusterAction);
        assertEquals(ApiKeys.CREATE_PARTITIONS.messageType.listeners(), ApiKeys.DELETE_PARTITIONS.messageType.listeners());
    }

    @Test
    void testConfirmPartitionDrainIsServedOnlyByControllers() {
        assertTrue(ApiKeys.controllerApis().contains(ApiKeys.CONFIRM_PARTITION_DRAIN));
        assertEquals(EnumSet.of(ApiMessageType.ListenerType.CONTROLLER),
            ApiKeys.CONFIRM_PARTITION_DRAIN.messageType.listeners());
        // Brokers do not serve it and clients cannot send it, directly or through forwarding.
        assertFalse(ApiKeys.brokerApis().contains(ApiKeys.CONFIRM_PARTITION_DRAIN));
        assertFalse(ApiKeys.clientApis().contains(ApiKeys.CONFIRM_PARTITION_DRAIN));
        assertFalse(ApiKeys.CONFIRM_PARTITION_DRAIN.inScope(ApiMessageType.ListenerType.BROKER));
        assertFalse(ApiKeys.CONFIRM_PARTITION_DRAIN.forwardable);
        assertEquals(0, ApiKeys.CONFIRM_PARTITION_DRAIN.oldestVersion());
        assertEquals(0, ApiKeys.CONFIRM_PARTITION_DRAIN.latestVersion());
    }

    @Test
    void testConfirmPartitionDrainIsNotFlaggedAsAClusterAction() {
        // The controller authorizes the request with CLUSTER_ACTION itself. Like the other broker-to-controller
        // APIs that were added after KRaft (AssignReplicasToDirs, ControllerRegistration), the key does not set
        // the flag that exempts error responses from throttling.
        assertFalse(ApiKeys.CONFIRM_PARTITION_DRAIN.clusterAction);
        assertEquals(ApiKeys.ASSIGN_REPLICAS_TO_DIRS.clusterAction, ApiKeys.CONFIRM_PARTITION_DRAIN.clusterAction);
        assertFalse(ApiKeys.CONFIRM_PARTITION_DRAIN.requiresDelayedAllocation);
    }

    @Test
    void testBothApisAreStableAndAdvertised() {
        for (ApiKeys apiKey : List.of(ApiKeys.DELETE_PARTITIONS, ApiKeys.CONFIRM_PARTITION_DRAIN)) {
            // Version 0 is not marked unstable, so it is advertised without unstable.api.versions.enable.
            assertEquals(0, apiKey.latestVersion(false));
            assertTrue(apiKey.isVersionEnabled((short) 0, false));
            assertFalse(apiKey.isVersionEnabled((short) 1, true));
            assertFalse(apiKey.isVersionDeprecated((short) 0));
            ApiVersionsResponseData.ApiVersion advertised = apiKey.toApiVersion(false).orElseThrow();
            assertEquals(apiKey.id, advertised.apiKey());
            assertEquals(0, advertised.minVersion());
            assertEquals(0, advertised.maxVersion());
        }
    }

    @Test
    void testDeletePartitionsIsAdvertisedOnBothListeners() {
        assertTrue(ApiKeys.DELETE_PARTITIONS.toApiVersionForApiResponse(false, ApiMessageType.ListenerType.BROKER).isPresent());
        assertTrue(ApiKeys.DELETE_PARTITIONS.toApiVersionForApiResponse(false, ApiMessageType.ListenerType.CONTROLLER).isPresent());
        assertTrue(ApiKeys.apisForListener(ApiMessageType.ListenerType.BROKER).contains(ApiKeys.DELETE_PARTITIONS));
        assertTrue(ApiKeys.apisForListener(ApiMessageType.ListenerType.CONTROLLER).contains(ApiKeys.DELETE_PARTITIONS));
        assertTrue(ApiKeys.apisForListener(ApiMessageType.ListenerType.CONTROLLER).contains(ApiKeys.CONFIRM_PARTITION_DRAIN));
        assertFalse(ApiKeys.apisForListener(ApiMessageType.ListenerType.BROKER).contains(ApiKeys.CONFIRM_PARTITION_DRAIN));
    }

    @Test
    void testBothApisHaveAThrottleTimeField() {
        for (ApiKeys apiKey : List.of(ApiKeys.DELETE_PARTITIONS, ApiKeys.CONFIRM_PARTITION_DRAIN)) {
            for (short version : apiKey.allVersions()) {
                assertTrue(apiKey.messageType.responseSchemas()[version].get("throttle_time_ms") != null,
                    apiKey + " v" + version + " must report the throttle time");
            }
        }
    }

    @Test
    void testBothApisAreFlexibleFromTheirFirstVersion() {
        for (ApiKeys apiKey : List.of(ApiKeys.DELETE_PARTITIONS, ApiKeys.CONFIRM_PARTITION_DRAIN)) {
            assertEquals(2, apiKey.requestHeaderVersion((short) 0));
            assertEquals(1, apiKey.responseHeaderVersion((short) 0));
            assertTrue(apiKey.hasValidVersion());
            assertTrue(apiKey.isVersionSupported((short) 0));
            assertFalse(apiKey.isVersionSupported((short) 1));
        }
    }

    @ParameterizedTest
    @ValueSource(shorts = {146, 147})
    void testFormerPartitionDeletionErrorCodesAreNotAssigned(short code) {
        // The design uses existing errors only. These two codes belonged to errors that were removed with it.
        for (Errors error : Errors.values())
            assertTrue(error.code() != code, error + " must not use code " + code);
        assertEquals(Errors.UNKNOWN_SERVER_ERROR, Errors.forCode(code));
    }

    @ParameterizedTest
    @ValueSource(strings = {"PARTITION_OPERATION_IN_PROGRESS", "INVALID_DELETE_PARTITION_COUNT"})
    void testFormerPartitionDeletionErrorsDoNotExist(String name) {
        assertThrows(IllegalArgumentException.class, () -> Errors.valueOf(name));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "org.apache.kafka.common.errors.PartitionOperationInProgressException",
        "org.apache.kafka.common.errors.InvalidDeletePartitionCountException"
    })
    void testFormerPartitionDeletionExceptionsDoNotExist(String className) {
        assertThrows(ClassNotFoundException.class, () -> Class.forName(className));
    }

    @ParameterizedTest
    @CsvSource({
        "UNKNOWN_TOPIC_OR_PARTITION, 3, true",
        "NOT_LEADER_OR_FOLLOWER, 6, true",
        "INVALID_TOPIC_EXCEPTION, 17, false",
        "TOPIC_AUTHORIZATION_FAILED, 29, false",
        "UNSUPPORTED_VERSION, 35, false",
        "INVALID_PARTITIONS, 37, false",
        "INVALID_REQUEST, 42, false",
        "TOPIC_DELETION_DISABLED, 73, false",
        "THROTTLING_QUOTA_EXCEEDED, 89, true"
    })
    void testErrorsOfTheDesignKeepTheirCodeAndRetriability(Errors error, short code, boolean retriable) {
        assertEquals(code, error.code());
        assertEquals(error, Errors.forCode(code));
        assertEquals(retriable, error.exception() instanceof RetriableException, error.toString());
    }

    @Test
    void testFencedWriteErrorMakesAProducerRefreshItsMetadata() {
        // A produce request to a fenced partition is answered with NOT_LEADER_OR_FOLLOWER, which a producer
        // retries after a metadata refresh. The refresh is what tells it that the partition is draining.
        assertTrue(Errors.NOT_LEADER_OR_FOLLOWER.exception() instanceof InvalidMetadataException);
        assertTrue(Errors.UNKNOWN_TOPIC_OR_PARTITION.exception() instanceof InvalidMetadataException);
    }

    @Test
    void testMetadataVersionRange() {
        assertEquals(0, ApiKeys.METADATA.oldestVersion());
        assertEquals(14, ApiKeys.METADATA.latestVersion());
        assertEquals(14, MetadataResponseData.HIGHEST_SUPPORTED_VERSION);
        assertEquals(14, MetadataRequestData.HIGHEST_SUPPORTED_VERSION);
    }

    @Test
    void testIsDrainingDefaultsToFalse() {
        assertFalse(new MetadataResponsePartition().isDraining());
        MetadataResponse.PartitionMetadata partition = new MetadataResponse.PartitionMetadata(Errors.NONE,
            new TopicPartition(TOPIC, 0), Optional.of(0), Optional.of(1), List.of(0), List.of(0), List.of());
        assertFalse(partition.isDraining, "The constructor without the flag describes an active partition");
    }

    @Test
    void testMetadataVersionFourteenRoundTripKeepsIsDraining() {
        MetadataResponse parsed = roundTrip(response(2), (short) 14);

        assertEquals(List.of(false, false, true, true), drainingFlags(parsed));
        assertEquals(response(2).data(), parsed.data());
    }

    @ParameterizedTest
    @ValueSource(shorts = {0, 1, 4, 5, 7, 8, 9, 10, 12, 13})
    void testMetadataBelowVersionFourteenDropsIsDrainingAndKeepsThePartition(short version) {
        // The flag is ignorable, so serializing a draining partition for an older client does not fail, and
        // every retained partition is still listed: legacy consumers keep reading draining partitions.
        MetadataResponse parsed = roundTrip(response(2), version);

        assertEquals(List.of(false, false, false, false), drainingFlags(parsed));
        assertEquals(4, parsed.topicMetadata().iterator().next().partitionMetadata().size());
        assertEquals(4, parsed.buildCluster().partitionCountForTopic(TOPIC));
    }

    @Test
    void testMetadataVersionFourteenWithoutDrainingPartitionsEqualsVersionThirteenOnTheWire() {
        MetadataResponse response = response(4);
        MetadataResponseData v13 = roundTrip(response, (short) 13).data();
        MetadataResponseData v14 = roundTrip(response, (short) 14).data();

        assertEquals(v13, v14);
        assertEquals(List.of(false, false, false, false), drainingFlags(roundTrip(response, (short) 14)));
    }

    @Test
    void testMetadataRequestHasNoNewFieldInVersionFourteen() {
        MetadataRequestData data = new MetadataRequestData()
            .setTopics(List.of(new MetadataRequestData.MetadataRequestTopic().setName(TOPIC).setTopicId(TOPIC_ID)))
            .setAllowAutoTopicCreation(false)
            .setIncludeTopicAuthorizedOperations(true);

        assertEquals(
            MessageUtil.toByteBufferAccessor(data, (short) 13).buffer(),
            MessageUtil.toByteBufferAccessor(data, (short) 14).buffer(),
            "Version 14 of the request must have the same wire format as version 13");
        MetadataRequest request = new MetadataRequest.Builder(data).build((short) 14);
        assertEquals(data, MetadataRequest.parse(request.serialize(), (short) 14).data());
    }

    @Test
    void testMetadataJsonContainsTheFlagFromVersionFourteen() {
        MetadataResponseData data = response(2).data();

        String v14 = MetadataResponseDataJsonConverter.write(data, (short) 14).toString();
        String v13 = MetadataResponseDataJsonConverter.write(data, (short) 13).toString();

        assertTrue(v14.contains("\"isDraining\":true"), v14);
        assertTrue(v14.contains("\"isDraining\":false"), v14);
        assertFalse(v13.contains("isDraining"), v13);
        assertEquals(data, MetadataResponseDataJsonConverter.read(
            MetadataResponseDataJsonConverter.write(data, (short) 14), (short) 14));
    }

    @Test
    void testPartitionMetadataExposesAndPrintsTheFlag() {
        MetadataResponse.PartitionMetadata draining = new MetadataResponse.PartitionMetadata(Errors.NONE,
            new TopicPartition(TOPIC, 3), Optional.of(0), Optional.of(5), List.of(0), List.of(0), List.of(), true);
        MetadataResponse.PartitionMetadata active = new MetadataResponse.PartitionMetadata(Errors.NONE,
            new TopicPartition(TOPIC, 0), Optional.of(0), Optional.of(5), List.of(0), List.of(0), List.of(), false);

        assertTrue(draining.isDraining);
        assertFalse(active.isDraining);
        assertTrue(draining.toString().contains("isDraining=true"));
        assertTrue(active.toString().contains("isDraining=false"));
    }

    @Test
    void testWithoutLeaderEpochKeepsTheFlag() {
        MetadataResponse.PartitionMetadata draining = new MetadataResponse.PartitionMetadata(Errors.NONE,
            new TopicPartition(TOPIC, 3), Optional.of(0), Optional.of(5), List.of(0), List.of(0), List.of(), true);

        MetadataResponse.PartitionMetadata withoutEpoch = draining.withoutLeaderEpoch();

        assertTrue(withoutEpoch.isDraining);
        assertEquals(Optional.empty(), withoutEpoch.leaderEpoch);
        assertEquals(Optional.of(0), withoutEpoch.leaderId);
    }

    @Test
    void testDrainingPartitionKeepsItsLeaderAndReplicasInTheResponse() {
        MetadataResponse parsed = roundTrip(response(2), (short) 14);

        for (MetadataResponse.PartitionMetadata partition : parsed.topicMetadata().iterator().next().partitionMetadata()) {
            assertEquals(Optional.of(0), partition.leaderId);
            assertEquals(Optional.of(7), partition.leaderEpoch);
            assertEquals(List.of(0), partition.replicaIds);
            assertEquals(List.of(0), partition.inSyncReplicaIds);
            assertEquals(Errors.NONE, partition.error);
        }
        // The cluster view of a plain response (as a consumer or the admin client uses it) lists all of them.
        assertEquals(4, parsed.buildCluster().partitionCountForTopic(TOPIC));
        assertEquals(4, parsed.buildCluster().availablePartitionsForTopic(TOPIC).size());
    }

    private static MetadataResponse response(int activeCount) {
        List<MetadataResponse.PartitionMetadata> partitions = new ArrayList<>();
        for (int partition = 0; partition < 4; partition++) {
            partitions.add(new MetadataResponse.PartitionMetadata(Errors.NONE, new TopicPartition(TOPIC, partition),
                Optional.of(0), Optional.of(7), List.of(0), List.of(0), List.of(), partition >= activeCount));
        }
        return RequestTestUtils.metadataResponse(List.of(BROKER), "cluster", 0, List.of(
            new MetadataResponse.TopicMetadata(Errors.NONE, TOPIC, TOPIC_ID, false, partitions,
                MetadataResponse.AUTHORIZED_OPERATIONS_OMITTED)));
    }

    private static MetadataResponse roundTrip(MetadataResponse response, short version) {
        return MetadataResponse.parse(MessageUtil.toByteBufferAccessor(response.data(), version), version);
    }

    private static List<Boolean> drainingFlags(MetadataResponse response) {
        return response.topicMetadata().iterator().next().partitionMetadata().stream()
            .sorted((left, right) -> Integer.compare(left.partition(), right.partition()))
            .map(partition -> partition.isDraining)
            .collect(Collectors.toList());
    }
}
