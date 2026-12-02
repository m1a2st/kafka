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
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData;
import org.apache.kafka.common.message.ConfirmPartitionDrainResponseData;
import org.apache.kafka.common.message.DeletePartitionsRequestData;
import org.apache.kafka.common.message.DeletePartitionsRequestData.DeletePartitionsTopic;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PartitionDrainProtocolTest {
    @Test
    void testDeletePartitionsForceTagRoundTrip() {
        DeletePartitionsRequestData data = new DeletePartitionsRequestData().setValidateOnly(true);
        data.topics().add(new DeletePartitionsTopic().setName("safe-topic").setCount(2));
        data.topics().add(new DeletePartitionsTopic().setName("forced-topic").setCount(1).setForce(true));
        DeletePartitionsRequest request = new DeletePartitionsRequest.Builder(data).build((short) 0);

        DeletePartitionsRequest parsed = DeletePartitionsRequest.parse(request.serialize(), (short) 0);

        assertTrue(parsed.data().validateOnly());
        assertFalse(parsed.data().topics().find("safe-topic").force());
        assertTrue(parsed.data().topics().find("forced-topic").force());
        assertEquals(data, parsed.data());
    }

    @Test
    void testConfirmPartitionDrainRoundTrip() {
        Uuid topicId = Uuid.randomUuid();
        ConfirmPartitionDrainRequestData data = new ConfirmPartitionDrainRequestData().setBrokerId(1).setBrokerEpoch(2);
        data.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(topicId).setPartitions(List.of(
            new ConfirmPartitionDrainRequestData.PartitionData().setPartitionIndex(3).setLeaderEpoch(5)
                .setPartitionEpoch(6).setMetadataOffset(101))));
        ConfirmPartitionDrainRequest request = new ConfirmPartitionDrainRequest.Builder(data).build((short) 0);

        assertEquals(data, ConfirmPartitionDrainRequest.parse(request.serialize(), (short) 0).data());

        ConfirmPartitionDrainResponseData responseData = new ConfirmPartitionDrainResponseData();
        responseData.topics().add(new ConfirmPartitionDrainResponseData.TopicData().setTopicId(topicId).setPartitions(List.of(
            new ConfirmPartitionDrainResponseData.PartitionData().setPartitionIndex(3),
            new ConfirmPartitionDrainResponseData.PartitionData().setPartitionIndex(4)
                .setErrorCode(Errors.FENCED_LEADER_EPOCH.code()))));
        ConfirmPartitionDrainResponse response = new ConfirmPartitionDrainResponse(responseData);

        assertEquals(responseData, ConfirmPartitionDrainResponse.parse(response.serialize((short) 0), (short) 0).data());
        assertEquals(Map.of(Errors.NONE, 2, Errors.FENCED_LEADER_EPOCH, 1), response.errorCounts());
        assertEquals(Errors.STALE_BROKER_EPOCH.code(), ((ConfirmPartitionDrainResponse)
            request.getErrorResponse(0, Errors.STALE_BROKER_EPOCH.exception())).data().errorCode());
    }

    @Test
    void testConfirmPartitionDrainIsServedOnlyByControllers() {
        assertTrue(ApiKeys.controllerApis().contains(ApiKeys.CONFIRM_PARTITION_DRAIN));
        // Brokers do not serve it and clients cannot send it, directly or through forwarding.
        assertFalse(ApiKeys.brokerApis().contains(ApiKeys.CONFIRM_PARTITION_DRAIN));
        assertFalse(ApiKeys.clientApis().contains(ApiKeys.CONFIRM_PARTITION_DRAIN));
        assertFalse(ApiKeys.CONFIRM_PARTITION_DRAIN.forwardable);
        assertEquals(0, ApiKeys.CONFIRM_PARTITION_DRAIN.oldestVersion());
        assertEquals(0, ApiKeys.CONFIRM_PARTITION_DRAIN.latestVersion());
    }

    @Test
    void testConfirmPartitionDrainErrorResponseFailsTheWholeRequest() {
        ConfirmPartitionDrainRequestData data = new ConfirmPartitionDrainRequestData().setBrokerId(1).setBrokerEpoch(2);
        data.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(Uuid.randomUuid()).setPartitions(List.of(
            new ConfirmPartitionDrainRequestData.PartitionData().setPartitionIndex(3))));
        ConfirmPartitionDrainRequest request = new ConfirmPartitionDrainRequest.Builder(data).build((short) 0);

        ConfirmPartitionDrainResponse response = (ConfirmPartitionDrainResponse)
            request.getErrorResponse(7, Errors.NOT_CONTROLLER.exception());

        assertEquals(Errors.NOT_CONTROLLER.code(), response.data().errorCode());
        assertEquals(7, response.throttleTimeMs());
        assertTrue(response.data().topics().isEmpty());
        assertEquals(Map.of(Errors.NOT_CONTROLLER, 1), response.errorCounts());
        response.maybeSetThrottleTimeMs(11);
        assertEquals(11, ConfirmPartitionDrainResponse.parse(response.serialize((short) 0), (short) 0).throttleTimeMs());
    }

    @Test
    void testConfirmPartitionDrainRequestWithoutPartitionsRoundTrips() {
        ConfirmPartitionDrainRequestData data = new ConfirmPartitionDrainRequestData().setBrokerId(1).setBrokerEpoch(-1L);
        ConfirmPartitionDrainRequest request = new ConfirmPartitionDrainRequest.Builder(data).build((short) 0);
        assertEquals(data, ConfirmPartitionDrainRequest.parse(request.serialize(), (short) 0).data());
        assertEquals(Map.of(Errors.NONE, 1), new ConfirmPartitionDrainResponse(new ConfirmPartitionDrainResponseData()).errorCounts());
    }
}
