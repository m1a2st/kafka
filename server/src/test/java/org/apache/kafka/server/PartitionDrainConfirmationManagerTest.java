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

package org.apache.kafka.server;

import org.apache.kafka.clients.ClientResponse;
import org.apache.kafka.clients.NodeApiVersions;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData;
import org.apache.kafka.common.message.ConfirmPartitionDrainResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.ConfirmPartitionDrainRequest;
import org.apache.kafka.common.requests.ConfirmPartitionDrainResponse;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.server.common.ControllerRequestCompletionHandler;
import org.apache.kafka.server.common.NodeToControllerChannelManager;
import org.apache.kafka.server.partition.PartitionDrainStatus;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PartitionDrainConfirmationManagerTest {
    private static final Uuid TOPIC_1 = Uuid.fromString("rTudty6ITOCcO_ldVyzZYg");
    private static final Uuid TOPIC_2 = Uuid.fromString("ZeAwvYt-Ro2suQudGUdbRg");

    static class RecordingChannelManager implements NodeToControllerChannelManager {
        final List<ConfirmPartitionDrainRequestData> requests = new ArrayList<>();
        boolean shutdown = false;

        @Override
        public void start() {
        }

        @Override
        public void shutdown() {
            shutdown = true;
        }

        @Override
        public Optional<NodeApiVersions> controllerApiVersions() {
            return Optional.empty();
        }

        @Override
        public void sendRequest(
            AbstractRequest.Builder<? extends AbstractRequest> request,
            ControllerRequestCompletionHandler callback
        ) {
            requests.add(((ConfirmPartitionDrainRequest) request.build()).data());
        }

        @Override
        public long getTimeoutMs() {
            return 0L;
        }
    }

    private final RecordingChannelManager channelManager = new RecordingChannelManager();
    private List<PartitionDrainStatus> statuses = List.of();

    // The check interval never elapses on the mock clock, so each test drives the manager directly.
    private final PartitionDrainConfirmationManager manager = new PartitionDrainConfirmationManager(
        new MockTime(), channelManager, 3, () -> 77L, () -> statuses, TimeUnit.HOURS.toMillis(1));

    @AfterEach
    void close() throws InterruptedException {
        manager.close();
        assertTrue(channelManager.shutdown);
    }

    private static PartitionDrainStatus ready(Uuid topicId, int partitionId) {
        return new PartitionDrainStatus(topicId, partitionId, 5, 9, 1000L, "");
    }

    private static Optional<ClientResponse> response(ConfirmPartitionDrainResponseData data) {
        return Optional.of(new ClientResponse(null, null, "", 0, 0, false,
            null, null, new ConfirmPartitionDrainResponse(data)));
    }

    @Test
    void testNothingIsSentWithoutPartitionsToConfirm() {
        manager.maybeConfirm();
        assertTrue(channelManager.requests.isEmpty());
    }

    @Test
    void testOnlyPartitionsThatAreSafeToRemoveAreConfirmed() {
        statuses = List.of(
            ready(TOPIC_1, 4),
            new PartitionDrainStatus(TOPIC_1, 5, 1, 2, 1000L, "transaction is unresolved"),
            ready(TOPIC_2, 0),
            ready(TOPIC_1, 6));
        manager.maybeConfirm();

        ConfirmPartitionDrainRequestData expected = new ConfirmPartitionDrainRequestData().setBrokerId(3).setBrokerEpoch(77L);
        expected.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(TOPIC_1).setPartitions(List.of(
            partition(4), partition(6))));
        expected.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(TOPIC_2).setPartitions(List.of(
            partition(0))));
        assertEquals(List.of(expected), channelManager.requests);
    }

    private static ConfirmPartitionDrainRequestData.PartitionData partition(int partitionId) {
        return new ConfirmPartitionDrainRequestData.PartitionData().setPartitionIndex(partitionId)
            .setLeaderEpoch(5).setPartitionEpoch(9).setMetadataOffset(1000L);
    }

    @Test
    void testBlockedPartitionsAloneSendNothing() {
        statuses = List.of(new PartitionDrainStatus(TOPIC_1, 5, 1, 2, 1000L, "insufficient in-sync replicas"));
        manager.maybeConfirm();
        assertTrue(channelManager.requests.isEmpty());
    }

    @Test
    void testConfirmationIsRepeatedUntilItNoLongerNeedsConfirming() {
        statuses = List.of(ready(TOPIC_1, 4));
        manager.maybeConfirm();
        // Nothing more is sent while the first request awaits its response.
        manager.maybeConfirm();
        assertEquals(1, channelManager.requests.size());

        // The controller accepted it, but its record has not reached this broker's metadata yet.
        ConfirmPartitionDrainResponseData accepted = new ConfirmPartitionDrainResponseData();
        accepted.topics().add(new ConfirmPartitionDrainResponseData.TopicData().setTopicId(TOPIC_1).setPartitions(List.of(
            new ConfirmPartitionDrainResponseData.PartitionData().setPartitionIndex(4))));
        manager.handleResponse(response(accepted));
        manager.maybeConfirm();
        assertEquals(2, channelManager.requests.size());

        // A timeout, a request-level error and a partition-level error are all retried by the next check.
        manager.handleResponse(Optional.empty());
        manager.maybeConfirm();
        assertEquals(3, channelManager.requests.size());
        manager.handleResponse(response(new ConfirmPartitionDrainResponseData().setErrorCode(Errors.STALE_BROKER_EPOCH.code())));
        manager.maybeConfirm();
        assertEquals(4, channelManager.requests.size());
        ConfirmPartitionDrainResponseData rejected = new ConfirmPartitionDrainResponseData();
        rejected.topics().add(new ConfirmPartitionDrainResponseData.TopicData().setTopicId(TOPIC_1).setPartitions(List.of(
            new ConfirmPartitionDrainResponseData.PartitionData().setPartitionIndex(4)
                .setErrorCode(Errors.INVALID_UPDATE_VERSION.code()))));
        manager.handleResponse(response(rejected));
        manager.maybeConfirm();
        assertEquals(5, channelManager.requests.size());

        // Once the confirmation is in the applied metadata, the partition is no longer supplied.
        manager.handleResponse(response(accepted));
        statuses = List.of();
        manager.maybeConfirm();
        assertEquals(5, channelManager.requests.size());
    }

    @Test
    void testRequestSizeIsBounded() {
        List<PartitionDrainStatus> many = new ArrayList<>();
        for (int i = 0; i < ConfirmPartitionDrainRequest.MAX_PARTITIONS_PER_REQUEST + 10; i++) {
            many.add(ready(TOPIC_1, i));
        }
        statuses = many;
        manager.maybeConfirm();
        assertEquals(ConfirmPartitionDrainRequest.MAX_PARTITIONS_PER_REQUEST,
            channelManager.requests.get(0).topics().get(0).partitions().size());
    }
}
