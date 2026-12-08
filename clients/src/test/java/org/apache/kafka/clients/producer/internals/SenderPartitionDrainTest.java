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
package org.apache.kafka.clients.producer.internals;

import org.apache.kafka.clients.ApiVersions;
import org.apache.kafka.clients.ClientRequest;
import org.apache.kafka.clients.MockClient;
import org.apache.kafka.clients.NodeApiVersions;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.internals.ClusterResourceListeners;
import org.apache.kafka.common.message.AddPartitionsToTxnResponseData;
import org.apache.kafka.common.message.EndTxnResponseData;
import org.apache.kafka.common.message.InitProducerIdResponseData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MutableRecordBatch;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.requests.AddPartitionsToTxnRequest;
import org.apache.kafka.common.requests.AddPartitionsToTxnResponse;
import org.apache.kafka.common.requests.EndTxnRequest;
import org.apache.kafka.common.requests.EndTxnResponse;
import org.apache.kafka.common.requests.FindCoordinatorResponse;
import org.apache.kafka.common.requests.InitProducerIdRequest;
import org.apache.kafka.common.requests.InitProducerIdResponse;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.ProduceResponse;
import org.apache.kafka.common.requests.RequestTestUtils;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.internals.LogContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests of how the sender delivers batches of a partition that is draining, was reopened, or was removed.
 * The network is mocked; the metadata, the accumulator, the transaction manager and the sender are the
 * production classes, and the sender is driven one iteration at a time.
 * <p>
 * A draining partition is no longer offered to partition selection, but the batches that are already queued
 * for it keep their partition: they are sent to its leader, which accepts them during the write grace period
 * and rejects them with NOT_LEADER_OR_FOLLOWER once writes are fenced.
 */
class SenderPartitionDrainTest {
    private static final String TOPIC = "sender-partition-drain";
    private static final Uuid TOPIC_ID = Uuid.randomUuid();
    private static final Node BROKER = new Node(0, "localhost", 9092);
    private static final Node SECOND_BROKER = new Node(1, "localhost", 9093);
    private static final int LINGER_MS = 100;
    private static final int DELIVERY_TIMEOUT_MS = 2000;
    private static final int REQUEST_TIMEOUT_MS = 1000;
    private static final long RETRY_BACKOFF_MS = 50;
    private static final int BATCH_SIZE = 16 * 1024;

    private final MockTime time = new MockTime();
    private final LogContext logContext = new LogContext();
    private final ProducerMetadata metadata = new ProducerMetadata(0, 0, Long.MAX_VALUE, 60000,
        logContext, new ClusterResourceListeners());
    private final MockClient client = new MockClient(time, metadata);
    private final ApiVersions apiVersions = new ApiVersions();
    private Metrics metrics;
    private RecordAccumulator accumulator;
    private Sender sender;
    /** The leader epoch of every partition in the next metadata response. Tests that move a leader raise it. */
    private int leaderEpoch = 1;

    @BeforeEach
    void setUp() {
        apiVersions.update(BROKER.idString(), NodeApiVersions.create(ApiKeys.PRODUCE.id,
            ApiKeys.PRODUCE.oldestVersion(), ApiKeys.PRODUCE.latestVersion()));
        createSender(false, Integer.MAX_VALUE, null);
        metadata.add(TOPIC, time.milliseconds());
        updateMetadata(4, 4);
    }

    @AfterEach
    void tearDown() {
        accumulator.abortIncompleteBatches();
        accumulator.close();
        metrics.close();
    }

    // ------------------------------------------------------------------------------------------------
    // The write grace period: the partition is reported as draining and still accepts writes.
    // ------------------------------------------------------------------------------------------------

    @Test
    void testBatchInFlightWhenTheDrainBecomesVisibleCompletesNormally() throws Exception {
        Future<RecordMetadata> future = append(3);
        sendLingeredBatches();
        assertEquals(Set.of(3), partitionsInFlight());

        updateMetadata(2, 4);
        client.respond(produceResponse(3, 42L, Errors.NONE));
        sender.runOnce();

        assertTrue(future.isDone());
        assertEquals(3, future.get().partition());
        assertEquals(42L, future.get().offset());
    }

    /**
     * KIP "Producer": "Batches already assigned to a draining partition keep their original partition and are
     * delivered normally during the write grace period."
     */
    @Test
    void testBatchQueuedWhenTheDrainBecomesVisibleIsDeliveredDuringTheWriteGracePeriod() throws Exception {
        Future<RecordMetadata> future = append(3);
        sender.runOnce();
        assertFalse(client.hasInFlightRequests(), "The batch is still lingering");

        updateMetadata(2, 4);
        sendLingeredBatches();

        assertEquals(Set.of(3), partitionsInFlight());
        client.respond(produceResponse(3, 7L, Errors.NONE));
        sender.runOnce();
        assertEquals(7L, future.get().offset());
    }

    @Test
    void testQueuedBatchesOfDrainingAndActivePartitionsAreSentInTheSameRequest() throws Exception {
        Future<RecordMetadata> draining = append(3);
        Future<RecordMetadata> active = append(1);
        sender.runOnce();
        assertFalse(client.hasInFlightRequests(), "The batches are still lingering");

        updateMetadata(2, 4);
        sendLingeredBatches();

        // Both partitions have the same leader, so one request carries both batches.
        assertEquals(1, client.inFlightRequestCount());
        assertEquals(Set.of(1, 3), partitionsInFlight());
        client.respond(produceResponse(Map.of(1, 5L, 3, 6L)));
        sender.runOnce();
        assertEquals(1, active.get().partition());
        assertEquals(5L, active.get().offset());
        assertEquals(3, draining.get().partition());
        assertEquals(6L, draining.get().offset());
        assertFalse(accumulator.hasUndrained());

        // Nothing is left that could expire.
        time.sleep(DELIVERY_TIMEOUT_MS);
        sender.runOnce();
        assertFalse(client.hasInFlightRequests());
    }

    @Test
    void testQueuedBatchOfADrainingPartitionNeedsNoMetadataRefresh() throws Exception {
        append(3);
        updateMetadata(2, 4);
        int versionBefore = metadata.updateVersion();

        sendLingeredBatches();

        // The leader of the draining partition is known, so the batch is sent without asking for metadata.
        assertEquals(Set.of(3), partitionsInFlight());
        assertFalse(metadata.updateRequested());
        assertEquals(versionBefore, metadata.updateVersion());
    }

    @Test
    void testQueuedBatchIsSentWhenThePartitionIsReopenedBeforeItIsSent() throws Exception {
        Future<RecordMetadata> future = append(3);
        updateMetadata(2, 4);
        // CreatePartitions cancels the drain while the batch is still lingering.
        updateMetadata(4, 4);
        assertFalse(client.hasInFlightRequests());

        sendLingeredBatches();

        assertEquals(1, client.inFlightRequestCount(), "The reopened partition must be drained once, not twice");
        assertEquals(Set.of(3), partitionsInFlight());
        client.respond(produceResponse(3, 11L, Errors.NONE));
        sender.runOnce();
        assertEquals(3, future.get().partition());
        assertEquals(11L, future.get().offset());
    }

    @Test
    void testSeveralQueuedBatchesOfADrainingPartitionAreDeliveredInOrder() throws Exception {
        // Two batches for the same partition: the second record does not fit into the first batch.
        Future<RecordMetadata> first = accumulator.append(TOPIC, 3, time.milliseconds(), null, new byte[BATCH_SIZE - 200],
            Record.EMPTY_HEADERS, null, 1000, time.milliseconds(), metadata.fetch()).future;
        Future<RecordMetadata> second = accumulator.append(TOPIC, 3, time.milliseconds(), null, new byte[BATCH_SIZE - 200],
            Record.EMPTY_HEADERS, null, 1000, time.milliseconds(), metadata.fetch()).future;
        assertEquals(2, accumulator.getDeque(new TopicPartition(TOPIC, 3)).size());
        updateMetadata(2, 4);

        sendLingeredBatches();
        assertEquals(1, client.inFlightRequestCount(), "One batch per partition and request");
        client.respond(produceResponse(3, 0L, Errors.NONE));
        sender.runOnce();
        assertEquals(0L, first.get().offset());
        assertFalse(second.isDone());

        sender.runOnce();
        assertEquals(Set.of(3), partitionsInFlight());
        client.respond(produceResponse(3, 1L, Errors.NONE));
        sender.runOnce();

        assertEquals(1L, second.get().offset());
        assertFalse(accumulator.hasUndrained());
    }

    @Test
    void testRetriedBatchIsDeliveredDuringTheWriteGracePeriod() throws Exception {
        Future<RecordMetadata> future = append(3);
        sendLingeredBatches();
        assertEquals(Set.of(3), partitionsInFlight());

        // The first attempt fails for a reason that has nothing to do with the drain, and the drain
        // becomes visible before the retry.
        client.respond(produceResponse(3, -1L, Errors.NOT_ENOUGH_REPLICAS));
        sender.runOnce();
        assertFalse(future.isDone());
        updateMetadata(2, 4);
        sender.runOnce();
        assertFalse(client.hasInFlightRequests(), "The retry waits for its backoff");

        time.sleep(RETRY_BACKOFF_MS);
        sender.runOnce();

        assertEquals(Set.of(3), partitionsInFlight());
        client.respond(produceResponse(3, 9L, Errors.NONE));
        sender.runOnce();
        assertEquals(3, future.get().partition());
        assertEquals(9L, future.get().offset());
    }

    @Test
    void testBatchWhoseRequestWasDisconnectedIsDeliveredDuringTheWriteGracePeriod() throws Exception {
        Future<RecordMetadata> future = append(3);
        sendLingeredBatches();
        assertEquals(Set.of(3), partitionsInFlight());

        client.disconnect(BROKER.idString());
        updateMetadata(2, 4);
        sender.runOnce();
        assertFalse(future.isDone(), "A network failure is retriable");

        time.sleep(RETRY_BACKOFF_MS);
        runUntil(() -> partitionsInFlight().contains(3));
        client.respond(produceResponse(3, 21L, Errors.NONE));
        sender.runOnce();

        assertEquals(21L, future.get().offset());
    }

    @Test
    void testBatchBlockedByAnUnreadyNodeIsDeliveredDuringTheWriteGracePeriod() throws Exception {
        // The connection to the leader is not ready when the batch becomes sendable.
        client.delayReady(BROKER, 500);
        Future<RecordMetadata> future = append(3);
        sendLingeredBatches();
        assertFalse(client.hasInFlightRequests());

        updateMetadata(2, 4);
        sender.runOnce();
        assertFalse(client.hasInFlightRequests());
        assertTrue(accumulator.hasUndrained());

        time.sleep(500);
        sender.runOnce();

        assertEquals(Set.of(3), partitionsInFlight());
        client.respond(produceResponse(3, 3L, Errors.NONE));
        sender.runOnce();
        assertEquals(3L, future.get().offset());
    }

    @Test
    void testBatchBlockedBehindAnInFlightBatchIsDeliveredInOrderDuringTheWriteGracePeriod() throws Exception {
        // max.in.flight.requests.per.connection=1: a partition is muted while one of its batches is in flight.
        createSender(true, Integer.MAX_VALUE, null);
        Future<RecordMetadata> first = append(3);
        sendLingeredBatches();
        assertEquals(Set.of(3), partitionsInFlight());
        Future<RecordMetadata> second = append(3);

        updateMetadata(2, 4);
        sendLingeredBatches();
        assertEquals(1, client.inFlightRequestCount(), "The second batch waits for the first one");

        client.respond(produceResponse(3, 0L, Errors.NONE));
        sender.runOnce();
        assertEquals(0L, first.get().offset());
        sender.runOnce();
        assertEquals(Set.of(3), partitionsInFlight());
        client.respond(produceResponse(3, 1L, Errors.NONE));
        sender.runOnce();

        assertEquals(1L, second.get().offset());
        assertEquals(3, second.get().partition());
    }

    @Test
    void testDrainOfOnePartitionDoesNotDelayBatchesOfActivePartitions() throws Exception {
        updateMetadata(2, 4);
        List<Future<RecordMetadata>> futures = new ArrayList<>();
        futures.add(append(0));
        futures.add(append(1));

        sendLingeredBatches();

        assertEquals(Set.of(0, 1), partitionsInFlight());
        client.respond(produceResponse(Map.of(0, 10L, 1, 20L)));
        sender.runOnce();

        assertEquals(10L, futures.get(0).get().offset());
        assertEquals(20L, futures.get(1).get().offset());
        assertFalse(metadata.updateRequested(), "Draining partitions without queued batches need no refresh");
    }

    // ------------------------------------------------------------------------------------------------
    // Leaders of draining partitions.
    // ------------------------------------------------------------------------------------------------

    @Test
    void testBatchesOfDrainingPartitionsOnDifferentNodesGoToTheirLeaders() throws Exception {
        Future<RecordMetadata> onFirst = append(2);
        Future<RecordMetadata> onSecond = append(3);
        // Both partitions drain; partition 3 is now led by the second broker.
        leaderEpoch++;
        updateMetadata(metadataResponse(2, 4, Map.of(3, SECOND_BROKER.id())));

        sendLingeredBatches();
        runUntil(() -> client.inFlightRequestCount() == 2);

        assertEquals(Set.of(2), partitionsInFlight(BROKER));
        assertEquals(Set.of(3), partitionsInFlight(SECOND_BROKER));
        client.respondFrom(produceResponse(2, 4L, Errors.NONE), BROKER);
        client.respondFrom(produceResponse(3, 8L, Errors.NONE), SECOND_BROKER);
        sender.runOnce();
        sender.runOnce();
        assertEquals(4L, onFirst.get().offset());
        assertEquals(8L, onSecond.get().offset());
    }

    @Test
    void testQueuedBatchFollowsTheLeaderOfADrainingPartitionInNewMetadata() throws Exception {
        Future<RecordMetadata> future = append(3);
        updateMetadata(2, 4);
        // The draining partition moves to the second broker before the batch is sent.
        leaderEpoch++;
        updateMetadata(metadataResponse(2, 4, Map.of(3, SECOND_BROKER.id())));

        sendLingeredBatches();
        runUntil(client::hasInFlightRequests);

        assertEquals(Set.of(3), partitionsInFlight(SECOND_BROKER));
        assertEquals(Set.of(), partitionsInFlight(BROKER));
        client.respondFrom(produceResponse(3, 2L, Errors.NONE), SECOND_BROKER);
        sender.runOnce();
        assertEquals(2L, future.get().offset());
    }

    @Test
    void testRejectedBatchFollowsTheNewLeaderNamedInTheProduceResponse() throws Exception {
        Future<RecordMetadata> future = append(3);
        updateMetadata(2, 4);
        int drainEpoch = leaderEpoch;
        sendLingeredBatches();
        assertEquals(Set.of(3), partitionsInFlight(BROKER));

        // The leader of the draining partition changed. The old leader names the new one, which the producer
        // applies to the cached partition although it is not in the view for partition selection.
        client.respondFrom(produceResponseWithNewLeader(3, SECOND_BROKER, drainEpoch + 1), BROKER);
        sender.runOnce();
        assertFalse(future.isDone());
        assertEquals(SECOND_BROKER, metadata.fetchMetadataSnapshot().leaderFor(new TopicPartition(TOPIC, 3)));
        assertEquals(OptionalInt.of(drainEpoch + 1), metadata.fetchMetadataSnapshot().leaderEpochFor(new TopicPartition(TOPIC, 3)));
        assertNull(metadata.fetch().partition(new TopicPartition(TOPIC, 3)));

        // A retry after a leader change does not wait for the backoff.
        runUntil(() -> client.inFlightRequestCount(SECOND_BROKER.idString()) == 1);
        assertEquals(Set.of(3), partitionsInFlight(SECOND_BROKER));
        client.respondFrom(produceResponse(3, 77L, Errors.NONE), SECOND_BROKER);
        sender.runOnce();

        assertEquals(77L, future.get().offset());
        assertEquals(2, metadata.fetch().partitionCountForTopic(TOPIC));
    }

    @Test
    void testLeaderlessDrainingPartitionAsksForMetadataUntilALeaderIsKnown() throws Exception {
        Future<RecordMetadata> future = append(3);
        Map<Integer, Integer> leaders = new HashMap<>();
        leaders.put(3, null);
        updateMetadata(metadataResponse(2, 4, leaders));
        int versionBefore = metadata.updateVersion();

        sendLingeredBatches();

        // Without a leader the batch cannot be sent, as for any other partition.
        assertFalse(client.hasInFlightRequests());
        assertTrue(metadata.updateVersion() > versionBefore, "The sender must ask for the leader");
        assertFalse(future.isDone());

        updateMetadata(2, 4);
        sender.runOnce();

        assertEquals(Set.of(3), partitionsInFlight());
        client.respond(produceResponse(3, 1L, Errors.NONE));
        sender.runOnce();
        assertEquals(1L, future.get().offset());
    }

    // ------------------------------------------------------------------------------------------------
    // Writes are fenced: the leader answers NOT_LEADER_OR_FOLLOWER.
    // ------------------------------------------------------------------------------------------------

    @Test
    void testFencedBatchIsRetriedOnItsPartitionAndFailsAfterTheDeliveryTimeout() throws Exception {
        Future<RecordMetadata> future = append(3);
        Future<RecordMetadata> active = append(0);
        sendLingeredBatches();
        assertEquals(Set.of(0, 3), partitionsInFlight());

        // The grace period ended before this producer refreshed its metadata: the write is rejected, and
        // the refresh that the error triggers reports the partition as draining.
        client.prepareMetadataUpdate(metadataResponse(2, 4));
        client.respond(produceResponse(Map.of(0, 1L), Map.of(3, Errors.NOT_LEADER_OR_FOLLOWER)));
        sender.runOnce();
        assertEquals(1L, active.get().offset());
        assertFalse(future.isDone(), "NOT_LEADER_OR_FOLLOWER is retriable");
        sender.runOnce();
        assertEquals(2, metadata.fetch().partitionCountForTopic(TOPIC));

        int attempts = 1;
        long deadline = time.milliseconds() + DELIVERY_TIMEOUT_MS;
        while (!future.isDone() && time.milliseconds() <= deadline) {
            time.sleep(RETRY_BACKOFF_MS);
            sender.runOnce();
            if (client.hasInFlightRequests()) {
                // The retry goes to the same partition, never to an active one.
                assertEquals(Set.of(3), partitionsInFlight());
                attempts++;
                client.respond(produceResponse(3, -1L, Errors.NOT_LEADER_OR_FOLLOWER));
                sender.runOnce();
            }
        }

        assertTrue(attempts > 2, "The batch must be retried while it has time left, but was sent " + attempts + " times");
        ExecutionException failure = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(TimeoutException.class, failure.getCause());
        assertTrue(failure.getCause().getMessage().contains(TOPIC + "-3"), failure.getCause().getMessage());
        assertFalse(accumulator.hasUndrained());
    }

    @Test
    void testFencedBatchFailsWithTheBrokerErrorWhenItsRetriesAreExhausted() throws Exception {
        // retries=1: the batch is sent twice.
        createSender(false, 1, null);
        Future<RecordMetadata> future = append(3);
        sendLingeredBatches();
        client.prepareMetadataUpdate(metadataResponse(2, 4));
        client.respond(produceResponse(3, -1L, Errors.NOT_LEADER_OR_FOLLOWER));
        sender.runOnce();
        sender.runOnce();
        assertFalse(future.isDone());

        time.sleep(RETRY_BACKOFF_MS);
        sender.runOnce();
        assertEquals(Set.of(3), partitionsInFlight());
        client.respond(produceResponse(3, -1L, Errors.NOT_LEADER_OR_FOLLOWER));
        sender.runOnce();

        ExecutionException failure = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(NotLeaderOrFollowerException.class, failure.getCause());
        sender.runOnce();
        assertFalse(client.hasInFlightRequests(), "The failed batch must not be sent to another partition");
    }

    @Test
    void testFencedWriteRequestsAMetadataRefresh() throws Exception {
        append(3);
        sendLingeredBatches();
        assertFalse(metadata.updateRequested());

        client.respond(produceResponse(3, -1L, Errors.NOT_LEADER_OR_FOLLOWER));
        // The mock client answers the refresh in the next iteration, which shows as a new update version.
        int versionBefore = metadata.updateVersion();
        sender.runOnce();
        sender.runOnce();

        assertTrue(metadata.updateVersion() > versionBefore, "The error must make the producer refresh its metadata");
    }

    @Test
    void testEveryFencedAttemptRequestsAMetadataRefresh() throws Exception {
        Future<RecordMetadata> future = append(3);
        updateMetadata(2, 4);
        sendLingeredBatches();

        for (int attempt = 0; attempt < 3; attempt++) {
            assertEquals(Set.of(3), partitionsInFlight(), "attempt " + attempt);
            int versionBefore = metadata.updateVersion();
            client.respond(produceResponse(3, -1L, Errors.NOT_LEADER_OR_FOLLOWER));
            sender.runOnce();
            sender.runOnce();
            assertTrue(metadata.updateVersion() > versionBefore, "attempt " + attempt);
            assertFalse(future.isDone());
            time.sleep(RETRY_BACKOFF_MS);
            sender.runOnce();
        }
    }

    @Test
    void testFencedRetryWaitsForTheBackoff() throws Exception {
        Future<RecordMetadata> future = append(3);
        updateMetadata(2, 4);
        sendLingeredBatches();
        client.respond(produceResponse(3, -1L, Errors.NOT_LEADER_OR_FOLLOWER));
        sender.runOnce();
        sender.runOnce();

        // The leader has not changed, so the retry is not sent before the backoff has passed. The backoff
        // is jittered by up to 20 percent below the configured value.
        long shortestBackoffMs = RETRY_BACKOFF_MS * 4 / 5;
        time.sleep(shortestBackoffMs - 1);
        sender.runOnce();
        assertFalse(client.hasInFlightRequests());

        time.sleep(RETRY_BACKOFF_MS - shortestBackoffMs + 1);
        sender.runOnce();
        assertEquals(Set.of(3), partitionsInFlight());
        assertFalse(future.isDone());
    }

    @Test
    void testFencedBatchIsRetriedWhileMetadataStillListsThePartition() throws Exception {
        // A producer that only speaks Metadata v13 cannot see the drain. It behaves the same way.
        updateMetadata(legacyMetadataResponse(4));
        Future<RecordMetadata> future = append(3);
        sendLingeredBatches();
        client.respond(produceResponse(3, -1L, Errors.NOT_LEADER_OR_FOLLOWER));
        sender.runOnce();
        sender.runOnce();
        assertEquals(4, metadata.fetch().partitionCountForTopic(TOPIC));

        time.sleep(RETRY_BACKOFF_MS);
        sender.runOnce();
        assertEquals(Set.of(3), partitionsInFlight(), "The batch is sent to the same partition again");
        client.respond(produceResponse(3, -1L, Errors.NOT_LEADER_OR_FOLLOWER));
        sender.runOnce();
        assertFalse(future.isDone());

        time.sleep(DELIVERY_TIMEOUT_MS);
        sender.runOnce();
        sender.runOnce();

        ExecutionException failure = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(TimeoutException.class, failure.getCause());
    }

    @Test
    void testFencedBatchSucceedsWhenThePartitionIsReopenedBeforeItExpires() throws Exception {
        Future<RecordMetadata> future = append(3);
        sendLingeredBatches();
        client.prepareMetadataUpdate(metadataResponse(2, 4));
        client.respond(produceResponse(3, -1L, Errors.NOT_LEADER_OR_FOLLOWER));
        sender.runOnce();
        sender.runOnce();
        assertEquals(2, metadata.fetch().partitionCountForTopic(TOPIC));

        // The drain is cancelled; the reopened partition accepts the retried batch.
        updateMetadata(4, 4);
        time.sleep(RETRY_BACKOFF_MS);
        sender.runOnce();
        assertEquals(Set.of(3), partitionsInFlight());
        client.respond(produceResponse(3, 99L, Errors.NONE));
        sender.runOnce();

        assertEquals(99L, future.get().offset());
        assertEquals(3, future.get().partition());
    }

    @Test
    void testFencedBatchSucceedsOnALaterAttemptWhileThePartitionStillDrains() throws Exception {
        // The drain is cancelled on the controller; this producer still has the older metadata.
        Future<RecordMetadata> future = append(3);
        updateMetadata(2, 4);
        sendLingeredBatches();
        client.respond(produceResponse(3, -1L, Errors.NOT_LEADER_OR_FOLLOWER));
        sender.runOnce();
        sender.runOnce();

        time.sleep(RETRY_BACKOFF_MS);
        sender.runOnce();
        assertEquals(Set.of(3), partitionsInFlight());
        client.respond(produceResponse(3, 15L, Errors.NONE));
        sender.runOnce();

        assertEquals(15L, future.get().offset());
        assertEquals(2, metadata.fetch().partitionCountForTopic(TOPIC), "The view only changes with new metadata");
    }

    // ------------------------------------------------------------------------------------------------
    // The partition is removed.
    // ------------------------------------------------------------------------------------------------

    @Test
    void testBatchQueuedForARemovedPartitionExpiresWithoutAffectingOtherPartitions() throws Exception {
        Future<RecordMetadata> removed = append(3);
        Future<RecordMetadata> retained = append(0);

        // The partition is removed while its batch is still queued.
        updateMetadata(3, 3);
        sendLingeredBatches();

        assertEquals(Set.of(0), partitionsInFlight());
        client.respond(produceResponse(0, 1L, Errors.NONE));
        sender.runOnce();
        assertEquals(0, retained.get().partition());
        assertFalse(removed.isDone());

        time.sleep(DELIVERY_TIMEOUT_MS);
        sender.runOnce();

        assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, removed::get).getCause());

        // The accumulator still works for the remaining partitions.
        Future<RecordMetadata> next = append(2);
        sendLingeredBatches();
        assertEquals(Set.of(2), partitionsInFlight());
        client.respond(produceResponse(2, 3L, Errors.NONE));
        sender.runOnce();
        assertEquals(2, next.get().partition());
    }

    @Test
    void testBatchQueuedForADrainingPartitionThatIsThenRemovedExpires() throws Exception {
        // The leader connection is not ready for the whole drain, so the batch is never sent.
        client.delayReady(BROKER, 10 * DELIVERY_TIMEOUT_MS);
        Future<RecordMetadata> future = append(3);
        updateMetadata(2, 4);
        sendLingeredBatches();
        assertFalse(client.hasInFlightRequests());

        updateMetadata(2, 2);
        int versionBefore = metadata.updateVersion();
        sender.runOnce();
        assertTrue(metadata.updateVersion() > versionBefore, "A removed partition has no leader to send to");
        assertFalse(future.isDone());

        time.sleep(DELIVERY_TIMEOUT_MS);
        sender.runOnce();

        assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, future::get).getCause());
    }

    @Test
    void testWriteToARemovedPartitionIsRetriedUntilItExpires() throws Exception {
        Future<RecordMetadata> future = append(3);
        sendLingeredBatches();

        // The broker removed the partition while the request was on its way.
        client.prepareMetadataUpdate(metadataResponse(3, 3));
        client.respond(produceResponse(3, -1L, Errors.UNKNOWN_TOPIC_OR_PARTITION));
        sender.runOnce();
        assertFalse(future.isDone(), "UNKNOWN_TOPIC_OR_PARTITION is retriable");
        sender.runOnce();
        assertEquals(3, metadata.fetch().partitionCountForTopic(TOPIC));

        time.sleep(DELIVERY_TIMEOUT_MS);
        sender.runOnce();

        assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, future::get).getCause());
        assertFalse(client.hasInFlightRequests());
    }

    @Test
    void testBatchForARecreatedPartitionIsSent() throws Exception {
        updateMetadata(3, 3);
        Future<RecordMetadata> future = append(3);
        sendLingeredBatches();
        assertFalse(client.hasInFlightRequests(), "Partition 3 does not exist at the moment");

        // CreatePartitions creates the removed ID again before the batch expires.
        updateMetadata(4, 4);
        sender.runOnce();

        assertEquals(Set.of(3), partitionsInFlight());
        client.respond(produceResponse(3, 500L, Errors.NONE));
        sender.runOnce();
        assertEquals(500L, future.get().offset());
    }

    // ------------------------------------------------------------------------------------------------
    // Idempotent and transactional producers.
    // ------------------------------------------------------------------------------------------------

    @Test
    void testIdempotentQueuedBatchIsDeliveredDuringTheWriteGracePeriod() throws Exception {
        TransactionManager transactionManager = idempotentProducer(4711L, (short) 2);
        TopicPartition tp = new TopicPartition(TOPIC, 3);
        Future<RecordMetadata> first = append(3);
        Future<RecordMetadata> second = append(3);
        updateMetadata(2, 4);

        sendLingeredBatches();

        MutableRecordBatch batch = batchInFlight(3);
        assertEquals(4711L, batch.producerId());
        assertEquals(2, batch.producerEpoch());
        assertEquals(0, batch.baseSequence());
        assertEquals(1, batch.lastSequence());
        assertFalse(batch.isTransactional());
        client.respond(produceResponse(3, 30L, Errors.NONE));
        sender.runOnce();

        assertEquals(30L, first.get().offset());
        assertEquals(31L, second.get().offset());
        assertEquals(2, transactionManager.sequenceNumber(tp));
        assertEquals(OptionalInt.of(1), transactionManager.lastAckedSequence(tp));
    }

    @Test
    void testIdempotentBatchKeepsItsSequenceAcrossTheFencedRetry() throws Exception {
        TransactionManager transactionManager = idempotentProducer(4711L, (short) 0);
        TopicPartition tp = new TopicPartition(TOPIC, 3);
        Future<RecordMetadata> future = append(3);
        sendLingeredBatches();
        assertEquals(0, batchInFlight(3).baseSequence());

        client.prepareMetadataUpdate(metadataResponse(2, 4));
        client.respond(produceResponse(3, -1L, Errors.NOT_LEADER_OR_FOLLOWER));
        sender.runOnce();
        sender.runOnce();
        assertFalse(future.isDone());
        assertEquals(1, transactionManager.sequenceNumber(tp), "The sequence of the rejected batch stays assigned");

        time.sleep(RETRY_BACKOFF_MS);
        sender.runOnce();

        // The retry is the same batch: the broker can tell it from a new one by producer ID, epoch and sequence.
        MutableRecordBatch retried = batchInFlight(3);
        assertEquals(4711L, retried.producerId());
        assertEquals(0, retried.producerEpoch());
        assertEquals(0, retried.baseSequence());
        client.respond(produceResponse(3, 12L, Errors.NONE));
        sender.runOnce();

        assertEquals(12L, future.get().offset());
        assertEquals(1, transactionManager.sequenceNumber(tp));
        assertEquals(OptionalInt.of(0), transactionManager.lastAckedSequence(tp));
        assertFalse(transactionManager.hasInflightBatches(tp));
    }

    @Test
    void testIdempotentBatchesOfADrainingPartitionAreRetriedInSequenceOrder() throws Exception {
        TransactionManager transactionManager = idempotentProducer(99L, (short) 0);
        TopicPartition tp = new TopicPartition(TOPIC, 3);
        Future<RecordMetadata> first = append(3);
        sendLingeredBatches();
        assertEquals(0, batchInFlight(3).baseSequence());
        // A second batch is appended and sent while the first one is in flight.
        Future<RecordMetadata> second = append(3);
        updateMetadata(2, 4);
        sendLingeredBatches();
        assertEquals(2, client.inFlightRequestCount());

        // Both are rejected and queued again.
        client.respond(produceResponse(3, -1L, Errors.NOT_LEADER_OR_FOLLOWER));
        client.respond(produceResponse(3, -1L, Errors.NOT_LEADER_OR_FOLLOWER));
        sender.runOnce();
        sender.runOnce();
        assertFalse(first.isDone());
        assertFalse(second.isDone());
        assertEquals(2, transactionManager.sequenceNumber(tp));

        // The batch with the lower sequence goes first, and the next one only after it has completed.
        time.sleep(RETRY_BACKOFF_MS);
        sender.runOnce();
        assertEquals(1, client.inFlightRequestCount());
        assertEquals(0, batchInFlight(3).baseSequence());
        client.respond(produceResponse(3, 40L, Errors.NONE));
        sender.runOnce();
        assertEquals(40L, first.get().offset());

        runUntil(client::hasInFlightRequests);
        assertEquals(1, batchInFlight(3).baseSequence());
        client.respond(produceResponse(3, 41L, Errors.NONE));
        sender.runOnce();

        assertEquals(41L, second.get().offset());
        assertEquals(OptionalInt.of(1), transactionManager.lastAckedSequence(tp));
    }

    @Test
    void testTransactionalBatchIsDeliveredAndCommittedDuringTheWriteGracePeriod() throws Exception {
        TransactionManager transactionManager = transactionalProducer(555L, (short) 1);
        TopicPartition tp = new TopicPartition(TOPIC, 3);
        transactionManager.beginTransaction();
        // The record was routed to partition 3 before the drain became visible.
        transactionManager.maybeAddPartition(tp);
        Future<RecordMetadata> future = append(3);
        updateMetadata(2, 4);

        client.prepareResponse(request -> request instanceof AddPartitionsToTxnRequest, addPartitionsToTxnResponse(tp));
        runUntil(() -> transactionManager.transactionContainsPartition(tp));
        time.sleep(LINGER_MS);
        runUntil(() -> partitionsInFlight().contains(3));

        MutableRecordBatch batch = batchInFlight(3);
        assertTrue(batch.isTransactional());
        assertEquals(555L, batch.producerId());
        assertEquals(1, batch.producerEpoch());
        assertEquals(0, batch.baseSequence());
        client.respond(request -> request instanceof ProduceRequest, produceResponse(3, 70L, Errors.NONE));
        runUntil(future::isDone);
        assertEquals(70L, future.get().offset());

        // The transaction that includes the draining partition completes normally.
        TransactionalRequestResult commit = transactionManager.beginCommit();
        runUntil(() -> countRequests(ApiKeys.END_TXN) == 1);
        client.respond(request -> request instanceof EndTxnRequest,
            new EndTxnResponse(new EndTxnResponseData().setErrorCode(Errors.NONE.code())));
        runUntil(transactionManager::isReady);

        assertTrue(commit.isSuccessful());
        assertFalse(transactionManager.hasInflightBatches(tp));
    }

    @Test
    void testTransactionWaitsForTheQueuedBatchOfADrainingPartitionBeforeItCommits() throws Exception {
        TransactionManager transactionManager = transactionalProducer(555L, (short) 1);
        TopicPartition tp = new TopicPartition(TOPIC, 3);
        transactionManager.beginTransaction();
        transactionManager.maybeAddPartition(tp);
        client.prepareResponse(request -> request instanceof AddPartitionsToTxnRequest, addPartitionsToTxnResponse(tp));
        runUntil(() -> transactionManager.transactionContainsPartition(tp));
        Future<RecordMetadata> future = append(3);
        updateMetadata(2, 4);

        // The commit flushes the lingering batch first; the draining partition must not hold it back.
        TransactionalRequestResult commit = transactionManager.beginCommit();
        runUntil(() -> partitionsInFlight().contains(3));
        assertEquals(0, countRequests(ApiKeys.END_TXN), "EndTxn must wait for the produce request");
        client.respond(request -> request instanceof ProduceRequest, produceResponse(3, 5L, Errors.NONE));
        runUntil(() -> countRequests(ApiKeys.END_TXN) == 1);
        assertEquals(5L, future.get().offset());
        client.respond(request -> request instanceof EndTxnRequest,
            new EndTxnResponse(new EndTxnResponseData().setErrorCode(Errors.NONE.code())));
        runUntil(transactionManager::isReady);

        assertTrue(commit.isSuccessful());
    }

    // ------------------------------------------------------------------------------------------------
    // Fixture.
    // ------------------------------------------------------------------------------------------------

    private void createSender(boolean guaranteeMessageOrder, int retries, TransactionManager transactionManager) {
        if (accumulator != null) {
            accumulator.abortIncompleteBatches();
            accumulator.close();
            metrics.close();
        }
        metrics = new Metrics(time);
        accumulator = new RecordAccumulator(logContext, BATCH_SIZE, Compression.NONE, LINGER_MS, RETRY_BACKOFF_MS,
            RETRY_BACKOFF_MS, DELIVERY_TIMEOUT_MS, metrics, "producer-metrics", time, transactionManager,
            new BufferPool(1024 * 1024, BATCH_SIZE, metrics, time, "producer-metrics"));
        sender = new Sender(logContext, client, metadata, accumulator, guaranteeMessageOrder, 1024 * 1024, (short) -1,
            retries, new SenderMetricsRegistry(metrics), time, REQUEST_TIMEOUT_MS, RETRY_BACKOFF_MS, transactionManager);
    }

    /**
     * Replace the sender by one of an idempotent producer that has its producer ID.
     */
    private TransactionManager idempotentProducer(long producerId, short epoch) {
        TransactionManager transactionManager = new TransactionManager(logContext, null, 0, RETRY_BACKOFF_MS,
            apiVersions, metadata, false);
        createSender(false, Integer.MAX_VALUE, transactionManager);
        client.prepareResponse(request -> request instanceof InitProducerIdRequest, initProducerIdResponse(producerId, epoch));
        runUntil(transactionManager::hasProducerId);
        assertEquals(producerId, transactionManager.producerIdAndEpoch().producerId);
        assertEquals(epoch, transactionManager.producerIdAndEpoch().epoch);
        return transactionManager;
    }

    /**
     * Replace the sender by one of a transactional producer whose initTransactions() has completed.
     */
    private TransactionManager transactionalProducer(long producerId, short epoch) {
        TransactionManager transactionManager = new TransactionManager(logContext, "transactional-id", 60000,
            RETRY_BACKOFF_MS, apiVersions, metadata, false);
        createSender(false, Integer.MAX_VALUE, transactionManager);
        TransactionalRequestResult result = transactionManager.initializeTransactions(false);
        client.prepareResponse(FindCoordinatorResponse.prepareResponse(Errors.NONE, "transactional-id", BROKER));
        sender.runOnce();
        sender.runOnce();
        client.prepareResponse(request -> request instanceof InitProducerIdRequest, initProducerIdResponse(producerId, epoch));
        runUntil(transactionManager::hasProducerId);
        result.await(10, TimeUnit.SECONDS, "initTransactions did not complete");
        return transactionManager;
    }

    private static InitProducerIdResponse initProducerIdResponse(long producerId, short epoch) {
        return new InitProducerIdResponse(new InitProducerIdResponseData()
            .setErrorCode(Errors.NONE.code()).setProducerId(producerId).setProducerEpoch(epoch));
    }

    private static AddPartitionsToTxnResponse addPartitionsToTxnResponse(TopicPartition tp) {
        AddPartitionsToTxnResponseData.AddPartitionsToTxnResult result = AddPartitionsToTxnResponse.resultForTransaction(
            AddPartitionsToTxnResponse.V3_AND_BELOW_TXN_ID, Map.of(tp, Errors.NONE));
        return new AddPartitionsToTxnResponse(new AddPartitionsToTxnResponseData()
            .setResultsByTopicV3AndBelow(result.topicResults()));
    }

    private Future<RecordMetadata> append(int partition) throws InterruptedException {
        return accumulator.append(TOPIC, partition, time.milliseconds(), "key".getBytes(), "value".getBytes(),
            Record.EMPTY_HEADERS, null, 1000, time.milliseconds(), metadata.fetch()).future;
    }

    /**
     * Let the linger time pass and run the sender, so that every batch that can be sent is in flight.
     */
    private void sendLingeredBatches() {
        time.sleep(LINGER_MS);
        sender.runOnce();
    }

    private void runUntil(BooleanSupplier condition) {
        for (int i = 0; i < 10 && !condition.getAsBoolean(); i++)
            sender.runOnce();
        assertTrue(condition.getAsBoolean(), "The condition was not met after ten iterations of the sender");
    }

    private int countRequests(ApiKeys apiKey) {
        int count = 0;
        for (ClientRequest request : client.requests()) {
            if (request.apiKey() == apiKey)
                count++;
        }
        return count;
    }

    private Set<Integer> partitionsInFlight() {
        return partitionsInFlight(null);
    }

    /**
     * The partitions of the produce requests in flight, to the given node or to any node if it is null.
     */
    private Set<Integer> partitionsInFlight(Node node) {
        Set<Integer> partitions = new HashSet<>();
        for (ClientRequest request : client.requests()) {
            if (request.apiKey() == ApiKeys.PRODUCE && (node == null || node.idString().equals(request.destination()))) {
                ProduceRequest produce = (ProduceRequest) request.requestBuilder().build();
                produce.data().topicData().forEach(topic ->
                    topic.partitionData().forEach(partition -> partitions.add(partition.index())));
            }
        }
        return partitions;
    }

    /**
     * The only record batch of the given partition in the produce requests in flight.
     */
    private MutableRecordBatch batchInFlight(int partition) {
        List<MutableRecordBatch> batches = new ArrayList<>();
        for (ClientRequest request : client.requests()) {
            if (request.apiKey() == ApiKeys.PRODUCE) {
                ProduceRequest produce = (ProduceRequest) request.requestBuilder().build();
                produce.data().topicData().forEach(topic -> topic.partitionData().forEach(partitionData -> {
                    if (partitionData.index() == partition)
                        ((MemoryRecords) partitionData.records()).batches().forEach(batches::add);
                }));
            }
        }
        assertEquals(1, batches.size(), "Expected one batch in flight for partition " + partition);
        return batches.get(0);
    }

    private void updateMetadata(int activeCount, int retainedCount) {
        updateMetadata(metadataResponse(activeCount, retainedCount));
    }

    private void updateMetadata(MetadataResponse response) {
        client.updateMetadata(response);
    }

    private MetadataResponse metadataResponse(int activeCount, int retainedCount) {
        return metadataResponse(activeCount, retainedCount, Map.of());
    }

    /**
     * @param leaders the leader of the partitions that are not led by the first broker; a null value is a
     *                partition without a leader
     */
    private MetadataResponse metadataResponse(int activeCount, int retainedCount, Map<Integer, Integer> leaders) {
        // Starting, cancelling or completing a drain does not change the leader epoch of a partition.
        int epoch = leaderEpoch;
        List<MetadataResponse.PartitionMetadata> partitions = new ArrayList<>();
        for (int partition = 0; partition < retainedCount; partition++) {
            Optional<Integer> leader = leaders.containsKey(partition) ?
                Optional.ofNullable(leaders.get(partition)) : Optional.of(BROKER.id());
            partitions.add(new MetadataResponse.PartitionMetadata(Errors.NONE, new TopicPartition(TOPIC, partition),
                leader, Optional.of(epoch), List.of(BROKER.id(), SECOND_BROKER.id()),
                List.of(BROKER.id(), SECOND_BROKER.id()), List.of(), partition >= activeCount));
        }
        return RequestTestUtils.metadataResponse(List.of(BROKER, SECOND_BROKER), "cluster", BROKER.id(), List.of(
            new MetadataResponse.TopicMetadata(Errors.NONE, TOPIC, TOPIC_ID, false, partitions,
                MetadataResponse.AUTHORIZED_OPERATIONS_OMITTED)));
    }

    /**
     * What a client receives that negotiated Metadata v13: every retained partition, without the drain flag.
     */
    private MetadataResponse legacyMetadataResponse(int retainedCount) {
        MetadataResponse response = metadataResponse(2, retainedCount);
        return MetadataResponse.parse(MessageUtil.toByteBufferAccessor(response.data(), (short) 13), (short) 13);
    }

    private static ProduceResponse produceResponse(int partition, long offset, Errors error) {
        ProduceResponseData data = new ProduceResponseData();
        data.responses().add(new ProduceResponseData.TopicProduceResponse().setTopicId(TOPIC_ID).setName(TOPIC)
            .setPartitionResponses(List.of(new ProduceResponseData.PartitionProduceResponse()
                .setIndex(partition).setBaseOffset(offset).setErrorCode(error.code()))));
        return new ProduceResponse(data);
    }

    private static ProduceResponse produceResponse(Map<Integer, Long> offsets) {
        return produceResponse(offsets, Map.of());
    }

    private static ProduceResponse produceResponse(Map<Integer, Long> offsets, Map<Integer, Errors> errors) {
        List<ProduceResponseData.PartitionProduceResponse> partitions = new ArrayList<>();
        offsets.forEach((partition, offset) -> partitions.add(new ProduceResponseData.PartitionProduceResponse()
            .setIndex(partition).setBaseOffset(offset)));
        errors.forEach((partition, error) -> partitions.add(new ProduceResponseData.PartitionProduceResponse()
            .setIndex(partition).setBaseOffset(-1L).setErrorCode(error.code())));
        ProduceResponseData data = new ProduceResponseData();
        data.responses().add(new ProduceResponseData.TopicProduceResponse().setTopicId(TOPIC_ID).setName(TOPIC)
            .setPartitionResponses(partitions));
        return new ProduceResponse(data);
    }

    /**
     * A NOT_LEADER_OR_FOLLOWER answer that names the current leader of the partition (KIP-951).
     */
    private static ProduceResponse produceResponseWithNewLeader(int partition, Node newLeader, int newLeaderEpoch) {
        ProduceResponseData data = new ProduceResponseData();
        data.responses().add(new ProduceResponseData.TopicProduceResponse().setTopicId(TOPIC_ID).setName(TOPIC)
            .setPartitionResponses(List.of(new ProduceResponseData.PartitionProduceResponse()
                .setIndex(partition).setBaseOffset(-1L).setErrorCode(Errors.NOT_LEADER_OR_FOLLOWER.code())
                .setCurrentLeader(new ProduceResponseData.LeaderIdAndEpoch()
                    .setLeaderId(newLeader.id()).setLeaderEpoch(newLeaderEpoch)))));
        data.nodeEndpoints().add(new ProduceResponseData.NodeEndpoint()
            .setNodeId(newLeader.id()).setHost(newLeader.host()).setPort(newLeader.port()));
        return new ProduceResponse(data);
    }
}
