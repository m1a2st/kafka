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
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.message.BrokerHeartbeatResponseData;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData;
import org.apache.kafka.common.message.ConfirmPartitionDrainResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.BrokerHeartbeatResponse;
import org.apache.kafka.common.requests.ConfirmPartitionDrainRequest;
import org.apache.kafka.common.requests.ConfirmPartitionDrainResponse;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.server.common.ControllerRequestCompletionHandler;
import org.apache.kafka.server.common.NodeToControllerChannelManager;
import org.apache.kafka.server.partition.PartitionDrainStatus;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PartitionDrainConfirmationManagerTest {
    private static final Uuid TOPIC_1 = Uuid.fromString("rTudty6ITOCcO_ldVyzZYg");
    private static final Uuid TOPIC_2 = Uuid.fromString("ZeAwvYt-Ro2suQudGUdbRg");

    static class RecordingChannelManager implements NodeToControllerChannelManager {
        final List<ConfirmPartitionDrainRequestData> requests = new CopyOnWriteArrayList<>();
        volatile boolean shutdown = false;
        // When set, every request is answered at once with a response that accepts all of its partitions.
        volatile boolean acceptImmediately = false;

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
            ConfirmPartitionDrainRequestData data = ((ConfirmPartitionDrainRequest) request.build()).data();
            requests.add(data);
            if (acceptImmediately) {
                callback.onComplete(response(accepting(data)).get());
            }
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
        return new PartitionDrainStatus(topicId, partitionId, 5, 9, 1000L, PartitionDrainStatus.NO_LOG_END_OFFSET, "");
    }

    private static Optional<ClientResponse> response(ConfirmPartitionDrainResponseData data) {
        return Optional.of(new ClientResponse(null, null, "", 0, 0, false,
            null, null, new ConfirmPartitionDrainResponse(data)));
    }

    private static ConfirmPartitionDrainResponseData accepting(ConfirmPartitionDrainRequestData request) {
        ConfirmPartitionDrainResponseData data = new ConfirmPartitionDrainResponseData();
        request.topics().forEach(topic -> data.topics().add(new ConfirmPartitionDrainResponseData.TopicData()
            .setTopicId(topic.topicId()).setPartitions(topic.partitions().stream().map(partition ->
                new ConfirmPartitionDrainResponseData.PartitionData().setPartitionIndex(partition.partitionIndex())).toList())));
        return data;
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
            new PartitionDrainStatus(TOPIC_1, 5, 1, 2, 1000L, PartitionDrainStatus.NO_LOG_END_OFFSET, "transaction is unresolved"),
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
        statuses = List.of(new PartitionDrainStatus(TOPIC_1, 5, 1, 2, 1000L, PartitionDrainStatus.NO_LOG_END_OFFSET, "ISR update is in progress"));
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

    @ParameterizedTest
    @ValueSource(strings = {"authentication", "disconnected", "timedOut", "versionMismatch", "unexpectedBody",
        "NOT_CONTROLLER", "STALE_BROKER_EPOCH", "CLUSTER_AUTHORIZATION_FAILED", "UNKNOWN_SERVER_ERROR"})
    void testEveryKindOfFailedRequestIsRetried(String failure) {
        ConfirmPartitionDrainResponse body = new ConfirmPartitionDrainResponse(new ConfirmPartitionDrainResponseData());
        ClientResponse failed = switch (failure) {
            case "authentication" -> new ClientResponse(null, null, "", 0, 0, false, false,
                null, new SaslAuthenticationException("denied"), null);
            case "disconnected" -> new ClientResponse(null, null, "", 0, 0, true, false, null, null, null);
            case "timedOut" -> new ClientResponse(null, null, "", 0, 0, true, true, null, null, null);
            case "versionMismatch" -> new ClientResponse(null, null, "", 0, 0, false, false,
                new UnsupportedVersionException("too old"), null, null);
            case "unexpectedBody" -> new ClientResponse(null, null, "", 0, 0, false, false, null, null,
                new BrokerHeartbeatResponse(new BrokerHeartbeatResponseData()));
            default -> new ClientResponse(null, null, "", 0, 0, false, false, null, null,
                new ConfirmPartitionDrainResponse(new ConfirmPartitionDrainResponseData()
                    .setErrorCode(Errors.valueOf(failure).code())));
        };
        assertTrue(PartitionDrainConfirmationManager.globalResponseError(Optional.of(failed)).isPresent());
        assertTrue(PartitionDrainConfirmationManager.globalResponseError(Optional.empty()).isPresent());
        assertEquals(Optional.empty(), PartitionDrainConfirmationManager.globalResponseError(
            Optional.of(new ClientResponse(null, null, "", 0, 0, false, false, null, null, body))));

        statuses = List.of(ready(TOPIC_1, 4));
        manager.maybeConfirm();
        manager.handleResponse(Optional.of(failed));
        manager.maybeConfirm();
        assertEquals(2, channelManager.requests.size());
        assertEquals(channelManager.requests.get(0), channelManager.requests.get(1));
    }

    @Test
    void testBrokerEpochIsReadForEveryRequest() {
        AtomicLong brokerEpoch = new AtomicLong(-1L);
        RecordingChannelManager channel = new RecordingChannelManager();
        try (PartitionDrainConfirmationManager restarting = new PartitionDrainConfirmationManager(
                new MockTime(), channel, 3, brokerEpoch::get, () -> statuses, TimeUnit.HOURS.toMillis(1))) {
            statuses = List.of(ready(TOPIC_1, 4));
            // Before the broker has registered, the controller rejects the request and nothing is lost.
            restarting.maybeConfirm();
            restarting.handleResponse(response(new ConfirmPartitionDrainResponseData()
                .setErrorCode(Errors.STALE_BROKER_EPOCH.code())));
            brokerEpoch.set(41L);
            restarting.maybeConfirm();
            restarting.handleResponse(Optional.empty());
            // The broker registered again, for example after its session expired.
            brokerEpoch.set(42L);
            restarting.maybeConfirm();
            assertEquals(List.of(-1L, 41L, 42L),
                channel.requests.stream().map(ConfirmPartitionDrainRequestData::brokerEpoch).toList());
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    @Test
    void testBlockedPartitionIsConfirmedOnceItBecomesSafe() {
        statuses = List.of(new PartitionDrainStatus(TOPIC_1, 5, 5, 9, 1000L, PartitionDrainStatus.NO_LOG_END_OFFSET, "transaction is unresolved"));
        manager.maybeConfirm();
        manager.maybeConfirm();
        assertTrue(channelManager.requests.isEmpty());

        // The transaction completed, and meanwhile the ISR changed and more metadata was applied.
        statuses = List.of(new PartitionDrainStatus(TOPIC_1, 5, 5, 10, 1200L, PartitionDrainStatus.NO_LOG_END_OFFSET, ""));
        manager.maybeConfirm();
        assertEquals(1, channelManager.requests.size());
        ConfirmPartitionDrainRequestData.PartitionData sent = channelManager.requests.get(0).topics().get(0).partitions().get(0);
        assertEquals(10, sent.partitionEpoch());
        assertEquals(1200L, sent.metadataOffset());
    }

    @Test
    void testEpochChangeIsConfirmedAgainWithTheNewEpochs() {
        statuses = List.of(ready(TOPIC_1, 4));
        manager.maybeConfirm();
        manager.handleResponse(response(accepting(channelManager.requests.get(0))));
        // The confirmation reached this broker's metadata, so there is nothing left to confirm.
        statuses = List.of();
        manager.maybeConfirm();
        assertEquals(1, channelManager.requests.size());

        // A follower left the ISR: the confirmation for the old partition epoch no longer counts.
        statuses = List.of(new PartitionDrainStatus(TOPIC_1, 4, 5, 10, 1100L, PartitionDrainStatus.NO_LOG_END_OFFSET, ""));
        manager.maybeConfirm();
        assertEquals(2, channelManager.requests.size());
        assertEquals(10, channelManager.requests.get(1).topics().get(0).partitions().get(0).partitionEpoch());
    }

    @Test
    void testRequestLimitSpansTopicsAndTheRestFollowsLater() {
        List<PartitionDrainStatus> many = new ArrayList<>();
        for (int i = 0; i < ConfirmPartitionDrainRequest.MAX_PARTITIONS_PER_REQUEST; i++) {
            many.add(ready(i % 2 == 0 ? TOPIC_1 : TOPIC_2, i));
        }
        many.add(ready(TOPIC_1, 100_000));
        many.add(ready(TOPIC_2, 100_001));
        statuses = many;
        manager.maybeConfirm();
        assertEquals(ConfirmPartitionDrainRequest.MAX_PARTITIONS_PER_REQUEST,
            channelManager.requests.get(0).topics().stream().mapToInt(topic -> topic.partitions().size()).sum());

        // The first batch is now in the applied metadata; the partitions that did not fit are confirmed next.
        manager.handleResponse(response(accepting(channelManager.requests.get(0))));
        statuses = many.subList(ConfirmPartitionDrainRequest.MAX_PARTITIONS_PER_REQUEST, many.size());
        manager.maybeConfirm();
        assertEquals(List.of(TOPIC_1, TOPIC_2),
            channelManager.requests.get(1).topics().stream().map(ConfirmPartitionDrainRequestData.TopicData::topicId).toList());
        assertEquals(2, channelManager.requests.get(1).topics().stream().mapToInt(topic -> topic.partitions().size()).sum());
    }

    @Test
    void testChecksRunOnTheirOwnUntilTheManagerIsClosed() throws Exception {
        RecordingChannelManager channel = new RecordingChannelManager();
        channel.acceptImmediately = true;
        AtomicInteger evaluations = new AtomicInteger();
        PartitionDrainConfirmationManager periodic = new PartitionDrainConfirmationManager(
            Time.SYSTEM, channel, 3, () -> 77L, () -> {
                // The first evaluation fails, as it could while a partition is being closed.
                if (evaluations.getAndIncrement() == 0) {
                    throw new IllegalStateException("partition is closing");
                }
                return List.of(ready(TOPIC_1, 4));
            }, 5L);
        try {
            // Accepted but not yet in the applied metadata: every check sends the confirmation again.
            TestUtils.waitForCondition(() -> channel.requests.size() >= 3,
                "The manager stopped checking after " + channel.requests.size() + " request(s)");
        } finally {
            periodic.close();
        }
        assertTrue(channel.shutdown);
        int sent = channel.requests.size();
        int evaluated = evaluations.get();
        Thread.sleep(50);
        assertEquals(sent, channel.requests.size());
        assertEquals(evaluated, evaluations.get());
    }

    // ---- the final offset of sealed partitions

    private static PartitionDrainStatus sealed(Uuid topicId, int partitionId, long logEndOffset) {
        return new PartitionDrainStatus(topicId, partitionId, 5, 9, 1000L, logEndOffset, "");
    }

    private static PartitionDrainStatus sealedButBlocked(Uuid topicId, int partitionId, String reason) {
        return new PartitionDrainStatus(topicId, partitionId, 5, 9, 1000L, PartitionDrainStatus.NO_LOG_END_OFFSET, reason);
    }

    private ConfirmPartitionDrainRequestData.PartitionData onlyPartitionOf(int requestIndex) {
        ConfirmPartitionDrainRequestData request = channelManager.requests.get(requestIndex);
        assertEquals(1, request.topics().size());
        assertEquals(1, request.topics().get(0).partitions().size());
        return request.topics().get(0).partitions().get(0);
    }

    @Test
    void testStatusDistinguishesConfirmationFromFinalOffset() {
        assertFalse(ready(TOPIC_1, 4).isFinalOffset());
        assertTrue(ready(TOPIC_1, 4).ready());
        assertTrue(sealed(TOPIC_1, 4, 0L).isFinalOffset());
        assertTrue(sealed(TOPIC_1, 4, 0L).ready());
        assertTrue(sealed(TOPIC_1, 4, 123L).isFinalOffset());
        PartitionDrainStatus blocked = sealedButBlocked(TOPIC_1, 4, "log records are not fully replicated");
        assertFalse(blocked.ready());
        assertFalse(blocked.isFinalOffset());
        assertEquals(-1L, PartitionDrainStatus.NO_LOG_END_OFFSET);
    }

    @Test
    void testConfirmationCarriesNoLogEndOffset() {
        statuses = List.of(ready(TOPIC_1, 4));
        manager.maybeConfirm();

        assertEquals(-1L, onlyPartitionOf(0).logEndOffset());
    }

    @ParameterizedTest
    @ValueSource(longs = {0L, 1L, 4242L, Long.MAX_VALUE})
    void testSealedPartitionReportsItsLogEndOffset(long logEndOffset) {
        statuses = List.of(sealed(TOPIC_1, 4, logEndOffset));
        manager.maybeConfirm();

        ConfirmPartitionDrainRequestData.PartitionData sent = onlyPartitionOf(0);
        assertEquals(4, sent.partitionIndex());
        assertEquals(5, sent.leaderEpoch());
        assertEquals(9, sent.partitionEpoch());
        assertEquals(1000L, sent.metadataOffset());
        assertEquals(logEndOffset, sent.logEndOffset());
    }

    @Test
    void testSealedPartitionWhoseLogIsNotFullyReplicatedReportsNothing() {
        statuses = List.of(sealedButBlocked(TOPIC_1, 4, "log records are not fully replicated"));
        manager.maybeConfirm();
        manager.maybeConfirm();

        assertTrue(channelManager.requests.isEmpty());
    }

    @Test
    void testSealedPartitionWhoseSealIsNotInstalledReportsNothing() {
        statuses = List.of(sealedButBlocked(TOPIC_1, 4, "the seal of the draining partition is not installed"));
        manager.maybeConfirm();

        assertTrue(channelManager.requests.isEmpty());
    }

    @Test
    void testFinalOffsetIsReportedOnceTheHighWatermarkReachesTheLogEnd() {
        statuses = List.of(sealedButBlocked(TOPIC_1, 4, "log records are not fully replicated"));
        manager.maybeConfirm();
        assertTrue(channelManager.requests.isEmpty());

        statuses = List.of(sealed(TOPIC_1, 4, 500L));
        manager.maybeConfirm();
        assertEquals(500L, onlyPartitionOf(0).logEndOffset());
    }

    @Test
    void testFinalOffsetIsRepeatedUntilItIsInTheAppliedMetadata() {
        statuses = List.of(sealed(TOPIC_1, 4, 500L));
        manager.maybeConfirm();
        manager.maybeConfirm();
        assertEquals(1, channelManager.requests.size(), "Nothing more is sent while the request is in flight");

        // Accepted by the controller, but the record with the final offset has not reached this broker.
        manager.handleResponse(response(accepting(channelManager.requests.get(0))));
        manager.maybeConfirm();
        assertEquals(2, channelManager.requests.size());
        assertEquals(channelManager.requests.get(0), channelManager.requests.get(1));

        // A lost response and a rejected report are retried as well.
        manager.handleResponse(Optional.empty());
        manager.maybeConfirm();
        assertEquals(3, channelManager.requests.size());
        ConfirmPartitionDrainResponseData rejected = new ConfirmPartitionDrainResponseData();
        rejected.topics().add(new ConfirmPartitionDrainResponseData.TopicData().setTopicId(TOPIC_1).setPartitions(List.of(
            new ConfirmPartitionDrainResponseData.PartitionData().setPartitionIndex(4)
                .setErrorCode(Errors.INVALID_UPDATE_VERSION.code()))));
        manager.handleResponse(response(rejected));
        manager.maybeConfirm();
        assertEquals(4, channelManager.requests.size());

        // The final offset is recorded, or the partition is removed: there is nothing left to report.
        manager.handleResponse(response(accepting(channelManager.requests.get(3))));
        statuses = List.of();
        manager.maybeConfirm();
        assertEquals(4, channelManager.requests.size());
    }

    @Test
    void testConfirmationIsFollowedByTheFinalOffsetOfTheSamePartition() {
        // Writes are fenced: the leader confirms that removal is safe.
        statuses = List.of(ready(TOPIC_1, 4));
        manager.maybeConfirm();
        assertEquals(-1L, onlyPartitionOf(0).logEndOffset());
        manager.handleResponse(response(accepting(channelManager.requests.get(0))));

        // Confirmed and waiting for the deadline: nothing to report.
        statuses = List.of();
        manager.maybeConfirm();
        assertEquals(1, channelManager.requests.size());

        // The controller sealed the partition: the leader reports where it ended.
        statuses = List.of(sealed(TOPIC_1, 4, 77L));
        manager.maybeConfirm();
        assertEquals(77L, onlyPartitionOf(1).logEndOffset());
    }

    @Test
    void testConfirmationsAndFinalOffsetsShareARequest() {
        statuses = List.of(
            ready(TOPIC_1, 3),
            sealed(TOPIC_1, 4, 100L),
            sealedButBlocked(TOPIC_1, 5, "log records are not fully replicated"),
            sealed(TOPIC_2, 7, 0L),
            ready(TOPIC_2, 6));
        manager.maybeConfirm();

        assertEquals(1, channelManager.requests.size());
        ConfirmPartitionDrainRequestData request = channelManager.requests.get(0);
        assertEquals(List.of(TOPIC_1, TOPIC_2),
            request.topics().stream().map(ConfirmPartitionDrainRequestData.TopicData::topicId).toList());
        assertEquals(List.of(3, 4),
            request.topics().get(0).partitions().stream().map(ConfirmPartitionDrainRequestData.PartitionData::partitionIndex).toList());
        assertEquals(List.of(-1L, 100L),
            request.topics().get(0).partitions().stream().map(ConfirmPartitionDrainRequestData.PartitionData::logEndOffset).toList());
        assertEquals(List.of(7, 6),
            request.topics().get(1).partitions().stream().map(ConfirmPartitionDrainRequestData.PartitionData::partitionIndex).toList());
        assertEquals(List.of(0L, -1L),
            request.topics().get(1).partitions().stream().map(ConfirmPartitionDrainRequestData.PartitionData::logEndOffset).toList());
    }

    @Test
    void testNewLeaderReportsItsOwnFinalOffset() {
        statuses = List.of(sealed(TOPIC_1, 4, 500L));
        manager.maybeConfirm();
        manager.handleResponse(Optional.empty());

        // Leadership moved to this broker again at a higher epoch, and its log ends elsewhere.
        statuses = List.of(new PartitionDrainStatus(TOPIC_1, 4, 6, 10, 1300L, 480L, ""));
        manager.maybeConfirm();

        ConfirmPartitionDrainRequestData.PartitionData sent = onlyPartitionOf(1);
        assertEquals(6, sent.leaderEpoch());
        assertEquals(10, sent.partitionEpoch());
        assertEquals(1300L, sent.metadataOffset());
        assertEquals(480L, sent.logEndOffset());
    }

    @Test
    void testFinalOffsetsCountTowardTheRequestLimit() {
        List<PartitionDrainStatus> many = new ArrayList<>();
        for (int i = 0; i < ConfirmPartitionDrainRequest.MAX_PARTITIONS_PER_REQUEST + 5; i++) {
            many.add(i % 2 == 0 ? sealed(TOPIC_1, i, i) : ready(TOPIC_1, i));
        }
        statuses = many;
        manager.maybeConfirm();

        assertEquals(ConfirmPartitionDrainRequest.MAX_PARTITIONS_PER_REQUEST,
            channelManager.requests.get(0).topics().get(0).partitions().size());
    }

    @Test
    void testBlockedPartitionsDoNotCountTowardTheRequestLimit() {
        List<PartitionDrainStatus> many = new ArrayList<>();
        for (int i = 0; i < ConfirmPartitionDrainRequest.MAX_PARTITIONS_PER_REQUEST; i++) {
            many.add(sealedButBlocked(TOPIC_1, i, "log records are not fully replicated"));
        }
        many.add(sealed(TOPIC_2, 0, 9L));
        statuses = many;
        manager.maybeConfirm();

        assertEquals(TOPIC_2, channelManager.requests.get(0).topics().get(0).topicId());
        assertEquals(9L, onlyPartitionOf(0).logEndOffset());
    }

    @Test
    void testEvaluationIntervalIsFixedAtTwoSeconds() {
        // The interval is not a configuration: it bounds how long a partition stays sealed.
        assertEquals(2000L, PartitionDrainConfirmationManager.EVALUATION_INTERVAL_MS);
    }

    @Test
    void testNothingIsEvaluatedBeforeTheIntervalElapsesAndOnceAfterIt() throws Exception {
        MockTime time = new MockTime();
        RecordingChannelManager channel = new RecordingChannelManager();
        AtomicInteger evaluations = new AtomicInteger();
        try (PartitionDrainConfirmationManager periodic = new PartitionDrainConfirmationManager(
                time, channel, 3, () -> 77L, () -> {
                    evaluations.incrementAndGet();
                    return List.of(sealed(TOPIC_1, 4, 12L));
                }, PartitionDrainConfirmationManager.EVALUATION_INTERVAL_MS)) {
            time.sleep(PartitionDrainConfirmationManager.EVALUATION_INTERVAL_MS - 1);
            Thread.sleep(50);
            assertEquals(0, evaluations.get());

            time.sleep(1);
            TestUtils.waitForCondition(() -> channel.requests.size() == 1, "The check did not run when its interval elapsed");
            assertEquals(12L, channel.requests.get(0).topics().get(0).partitions().get(0).logEndOffset());
        }
    }
}
