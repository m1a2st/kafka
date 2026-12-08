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
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData;
import org.apache.kafka.common.message.ConfirmPartitionDrainResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.ConfirmPartitionDrainRequest;
import org.apache.kafka.common.requests.ConfirmPartitionDrainResponse;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.queue.EventQueue;
import org.apache.kafka.queue.KafkaEventQueue;
import org.apache.kafka.server.common.ControllerRequestCompletionHandler;
import org.apache.kafka.server.common.NodeToControllerChannelManager;
import org.apache.kafka.server.common.TopicIdPartition;
import org.apache.kafka.server.partition.PartitionDrainStatus;

import org.slf4j.Logger;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.apache.kafka.common.requests.ConfirmPartitionDrainRequest.MAX_PARTITIONS_PER_REQUEST;

/**
 * Tells the controller when draining partitions led by this broker are safe to remove and, once they are sealed,
 * at which offset they ended.
 * <p>
 * The manager keeps no record of what it has sent. At a fixed interval it asks for the draining partitions
 * for which the metadata that this broker has applied is missing a confirmation or a final offset, and reports
 * the ones that can be reported now. A request is therefore repeated until the controller's record of it reaches
 * this broker, and a confirmation is sent again after a leader or partition epoch change makes the old one void.
 * <p>
 * This runs on its own thread and channel so that evaluating partitions can never delay broker heartbeats.
 */
public final class PartitionDrainConfirmationManager implements AutoCloseable {
    /**
     * The interval at which the draining partitions that this broker leads are evaluated. It is fixed: it is
     * short enough that a partition stays sealed for a few seconds only, and it is not a configuration.
     */
    public static final long EVALUATION_INTERVAL_MS = 2000L;

    private static final String MAYBE_CONFIRM_EVENT = "maybeConfirmPartitionDrains";

    private final Logger log;
    private final Time time;
    private final NodeToControllerChannelManager channelManager;
    private final int brokerId;
    private final Supplier<Long> brokerEpochSupplier;
    private final Supplier<List<PartitionDrainStatus>> unconfirmedStatusSupplier;
    private final long intervalNs;
    private final KafkaEventQueue eventQueue;

    /**
     * The last blocker logged for each unconfirmed partition. Only accessed from the event queue thread.
     */
    private final Map<TopicIdPartition, String> loggedBlockers = new HashMap<>();

    /**
     * True while a request is awaiting its response. Only accessed from the event queue thread.
     */
    private boolean inflight = false;

    /**
     * @param unconfirmedStatusSupplier Supplies the status of every draining partition that this broker leads
     *                                  and whose confirmation at its current partition epoch is not yet in the
     *                                  metadata applied by this broker.
     */
    public PartitionDrainConfirmationManager(
        Time time,
        NodeToControllerChannelManager channelManager,
        int brokerId,
        Supplier<Long> brokerEpochSupplier,
        Supplier<List<PartitionDrainStatus>> unconfirmedStatusSupplier,
        long intervalMs
    ) {
        LogContext logContext = new LogContext("[PartitionDrainConfirmationManager id=" + brokerId + "] ");
        this.log = logContext.logger(PartitionDrainConfirmationManager.class);
        this.time = time;
        this.channelManager = channelManager;
        this.brokerId = brokerId;
        this.brokerEpochSupplier = brokerEpochSupplier;
        this.unconfirmedStatusSupplier = unconfirmedStatusSupplier;
        this.intervalNs = TimeUnit.MILLISECONDS.toNanos(intervalMs);
        this.eventQueue = new KafkaEventQueue(time, logContext,
            "broker-" + brokerId + "-partition-drain-confirmation-manager-", new ShutdownEvent());
        channelManager.start();
        scheduleNextCheck();
    }

    @Override
    public void close() throws InterruptedException {
        eventQueue.close();
    }

    private void scheduleNextCheck() {
        eventQueue.scheduleDeferred(MAYBE_CONFIRM_EVENT,
            new EventQueue.DeadlineFunction(time.nanoseconds() + intervalNs),
            new MaybeConfirmEvent());
    }

    private class ShutdownEvent implements EventQueue.Event {
        @Override
        public void run() {
            try {
                channelManager.shutdown();
            } catch (Exception e) {
                log.error("Unexpected exception shutting down NodeToControllerChannelManager", e);
            }
        }
    }

    private class MaybeConfirmEvent implements EventQueue.Event {
        @Override
        public void run() {
            try {
                maybeConfirm();
            } finally {
                scheduleNextCheck();
            }
        }

        @Override
        public void handleException(Throwable e) {
            // The deferred event is cancelled when the queue shuts down.
            log.debug("Not checking draining partitions: {}", e.toString());
        }
    }

    // Visible for testing.
    void maybeConfirm() {
        if (inflight) {
            return;
        }
        Map<Uuid, ConfirmPartitionDrainRequestData.TopicData> topics = new LinkedHashMap<>();
        Map<TopicIdPartition, String> blockers = new HashMap<>();
        int numPartitions = 0;
        for (PartitionDrainStatus status : unconfirmedStatusSupplier.get()) {
            TopicIdPartition partition = new TopicIdPartition(status.topicId(), status.partitionId());
            if (!status.ready()) {
                blockers.put(partition, status.blockedReason());
                if (!status.blockedReason().equals(loggedBlockers.get(partition))) {
                    log.info("Nothing to report yet for draining partition {}: {}.", partition, status.blockedReason());
                }
            } else if (numPartitions < MAX_PARTITIONS_PER_REQUEST) {
                topics.computeIfAbsent(status.topicId(),
                    topicId -> new ConfirmPartitionDrainRequestData.TopicData().setTopicId(topicId)).
                    partitions().add(new ConfirmPartitionDrainRequestData.PartitionData().
                        setPartitionIndex(status.partitionId()).
                        setLeaderEpoch(status.leaderEpoch()).
                        setPartitionEpoch(status.partitionEpoch()).
                        setMetadataOffset(status.metadataOffset()).
                        setLogEndOffset(status.logEndOffset()));
                numPartitions++;
            }
        }
        loggedBlockers.clear();
        loggedBlockers.putAll(blockers);
        if (numPartitions == 0) {
            return;
        }
        ConfirmPartitionDrainRequestData request = new ConfirmPartitionDrainRequestData().
            setBrokerId(brokerId).
            setBrokerEpoch(brokerEpochSupplier.get());
        request.topics().addAll(topics.values());
        log.debug("Sending the confirmations and final offsets of {} draining partition(s).", numPartitions);
        inflight = true;
        channelManager.sendRequest(new ConfirmPartitionDrainRequest.Builder(request), new CompletionHandler());
    }

    private class CompletionHandler implements ControllerRequestCompletionHandler {
        @Override
        public void onTimeout() {
            eventQueue.append(() -> handleResponse(Optional.empty()));
        }

        @Override
        public void onComplete(ClientResponse response) {
            eventQueue.append(() -> handleResponse(Optional.of(response)));
        }
    }

    // Visible for testing.
    void handleResponse(Optional<ClientResponse> response) {
        inflight = false;
        Optional<String> globalError = globalResponseError(response);
        if (globalError.isPresent()) {
            // Nothing is tracked per request: the next check re-evaluates and confirms again.
            log.warn("Unable to confirm draining partitions: {}. Retrying.", globalError.get());
            return;
        }
        ConfirmPartitionDrainResponseData data =
            ((ConfirmPartitionDrainResponse) response.get().responseBody()).data();
        for (ConfirmPartitionDrainResponseData.TopicData topic : data.topics()) {
            for (ConfirmPartitionDrainResponseData.PartitionData partition : topic.partitions()) {
                Errors error = Errors.forCode(partition.errorCode());
                if (error != Errors.NONE) {
                    // Usually this broker's metadata is behind the controller's; the next check uses newer metadata.
                    log.info("The controller did not accept the drain confirmation for partition {}: {}.",
                        new TopicIdPartition(topic.topicId(), partition.partitionIndex()), error);
                }
            }
        }
    }

    static Optional<String> globalResponseError(Optional<ClientResponse> response) {
        if (response.isEmpty()) {
            return Optional.of("Timeout");
        }
        if (response.get().authenticationException() != null) {
            return Optional.of("AuthenticationException");
        }
        if (response.get().wasTimedOut()) {
            return Optional.of("Disconnected[Timeout]");
        }
        if (response.get().wasDisconnected()) {
            return Optional.of("Disconnected");
        }
        if (response.get().versionMismatch() != null) {
            return Optional.of("UnsupportedVersionException");
        }
        if (!(response.get().responseBody() instanceof ConfirmPartitionDrainResponse)) {
            return Optional.of("UnexpectedResponse");
        }
        Errors error = Errors.forCode(((ConfirmPartitionDrainResponse) response.get().responseBody()).data().errorCode());
        if (error != Errors.NONE) {
            return Optional.of("Response-level error: " + error.name());
        }
        return Optional.empty();
    }
}
