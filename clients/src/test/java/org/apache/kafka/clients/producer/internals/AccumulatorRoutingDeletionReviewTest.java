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

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.internals.ClusterResourceListeners;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.RequestTestUtils;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.internals.LogContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests of the record accumulator and its built-in partitioner when the partition count of a topic shrinks:
 * partitions that drain, are reopened, or are removed while their queues still exist.
 */
class AccumulatorRoutingDeletionReviewTest {
    private static final String TOPIC = "accumulator-deletion-review";
    private static final Uuid TOPIC_ID = Uuid.randomUuid();
    private static final Node BROKER = new Node(0, "localhost", 9092);
    private static final Node SECOND_BROKER = new Node(1, "localhost", 9093);
    private static final Node THIRD_BROKER = new Node(2, "localhost", 9094);
    private static final int SMALL_BATCH = 128;
    private static final int LARGE_BATCH = 16 * 1024;
    /** max.block.ms for an append. The mock clock does not advance, so no append in these tests runs out of it. */
    private static final long MAX_BLOCK_MS = 1000;

    private final MockTime time = new MockTime();
    private final LogContext logContext = new LogContext();
    private final ProducerMetadata metadata = new ProducerMetadata(0, 0, 60000, 60000,
        logContext, new ClusterResourceListeners());
    private final Metrics metrics = new Metrics();
    /** The value that the partitioner uses as its next random number. */
    private final AtomicInteger random = new AtomicInteger();
    /** If true, the partitioner draws increasing numbers, otherwise always the same one. */
    private boolean sequentialRandom = false;
    private final AtomicInteger selectedPartition = new AtomicInteger(RecordMetadata.UNKNOWN_PARTITION);
    private final RecordAccumulator.AppendCallbacks callbacks = new RecordAccumulator.AppendCallbacks() {
        @Override
        public void setPartition(int partition) {
            selectedPartition.set(partition);
        }

        @Override
        public void onCompletion(RecordMetadata recordMetadata, Exception exception) {
        }
    };
    private RecordAccumulator accumulator;
    private int leaderEpoch = 1;

    @AfterEach
    void tearDown() {
        if (accumulator != null) {
            accumulator.abortIncompleteBatches();
            accumulator.close();
        }
        metrics.close();
    }

    @Test
    void testRemovedPartitionQueuesCannotStarveAnUnvisitedActivePartition() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        random.set(1);
        // A keyed or explicit-partition workload has only visited IDs 0 and 2.
        // Deliver these records so that only their empty accumulator queues remain.
        appendFullBatch(0);
        appendFullBatch(2);
        accumulator.ready(metadata.fetchMetadataSnapshot(), 0);
        for (ProducerBatch batch : accumulator.drain(metadata.fetchMetadataSnapshot(), Set.of(BROKER),
            Integer.MAX_VALUE, 0).get(BROKER.id())) {
            batch.complete(0, 0);
            accumulator.completeAndDeallocateBatch(batch);
        }

        // IDs 2 and 3 drain. ID 1 is healthy and active, but has never had a queue.
        updateMetadata(2, 4);
        assertEquals(2, metadata.fetch().availablePartitionsForTopic(TOPIC).size());
        accumulator.ready(metadata.fetchMetadataSnapshot(), 1);

        appendUnkeyed(SMALL_BATCH);

        // Warmup must still use both active IDs. Controlled random index 1 selects ID 1.
        // Counting the old ID-2 queue incorrectly enables adaptive stats containing only ID 0.
        assertEquals(1, selectedPartition.get(),
            "A surviving active partition must remain eligible even if an old removed queue fills its warmup slot");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testLoadStatsCoverOnlyTheActivePartitions(boolean removed) throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        // Queue sizes 1, 3, 5 and 7 for the four partitions.
        int[] queueSizes = {1, 3, 5, 7};
        for (int partition = 0; partition < queueSizes.length; partition++) {
            for (int i = 0; i < queueSizes[partition]; i++)
                appendFullBatch(partition);
        }
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        // Frequencies 8 - size: 7 + 5 + 3 + 1.
        assertEquals(16, accumulator.getBuiltInPartitioner(TOPIC).loadStatsRangeEnd());

        // The tail drains (or is removed); its queues still hold their batches.
        if (removed)
            updateMetadata(2, 2);
        else
            updateMetadata(2, 4);
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        // Only the queues of partitions 0 and 1 count: sizes 1 and 3 give frequencies 3 and 1.
        assertEquals(4, accumulator.getBuiltInPartitioner(TOPIC).loadStatsRangeEnd());
        assertEquals(5, accumulator.getDeque(new TopicPartition(TOPIC, 2)).size(), "Queued batches keep their partition");
        assertEquals(7, accumulator.getDeque(new TopicPartition(TOPIC, 3)).size(), "Queued batches keep their partition");
    }

    @Test
    void testAdaptiveSelectionUsesOnlyActivePartitionsAfterADrain() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        int[] queueSizes = {1, 3, 5, 7};
        for (int partition = 0; partition < queueSizes.length; partition++) {
            for (int i = 0; i < queueSizes[partition]; i++)
                appendFullBatch(partition);
        }
        updateMetadata(2, 4);
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        sequentialRandom = true;
        // Prime the partitioner: a switch only happens after an append.
        appendUnkeyed(SMALL_BATCH);

        int[] frequencies = new int[4];
        int cycles = 3;
        for (int i = 0; i < 4 * cycles; i++) {
            appendUnkeyed(SMALL_BATCH);
            ++frequencies[selectedPartition.get()];
        }

        // Three out of four switches go to the shorter queue of partition 0, none to the draining tail.
        assertEquals(3 * cycles, frequencies[0]);
        assertEquals(cycles, frequencies[1]);
        assertEquals(0, frequencies[2]);
        assertEquals(0, frequencies[3]);
    }

    @Test
    void testStaleLoadStatsNeverSelectADrainingPartition() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        int[] queueSizes = {7, 5, 3, 1};
        for (int partition = 0; partition < queueSizes.length; partition++) {
            for (int i = 0; i < queueSizes[partition]; i++)
                appendFullBatch(partition);
        }
        // The load statistics favour partitions 2 and 3, which start draining before the sender's next pass.
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        updateMetadata(2, 4);
        sequentialRandom = true;

        Set<Integer> selected = new HashSet<>();
        for (int i = 0; i < 64; i++) {
            appendUnkeyed(SMALL_BATCH);
            selected.add(selectedPartition.get());
        }

        assertEquals(Set.of(0, 1), selected);
    }

    @Test
    void testWarmupStartsAgainForAReopenedPartitionWithoutAQueue() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(2, 3);
        // Both active partitions have queues of different length, so adaptive partitioning is in use.
        appendFullBatch(0);
        appendFullBatch(1);
        appendFullBatch(1);
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        assertEquals(3, accumulator.getBuiltInPartitioner(TOPIC).loadStatsRangeEnd());

        // Partition 2 is reopened. It has no queue yet, so load statistics would never select it.
        updateMetadata(3, 3);
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        sequentialRandom = true;

        Set<Integer> selected = new HashSet<>();
        for (int i = 0; i < 12; i++) {
            appendUnkeyed(SMALL_BATCH);
            selected.add(selectedPartition.get());
        }

        assertEquals(Set.of(0, 1, 2), selected, "Uniform selection must reach the reopened partition");
    }

    @Test
    void testDrainedThenReopenedPartitionWithAnOldQueueCountsAgain() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(3, 3);
        appendFullBatch(0);
        appendFullBatch(1);
        appendFullBatch(1);
        appendFullBatch(2);
        appendFullBatch(2);
        appendFullBatch(2);
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        // Sizes 1, 2, 3 give frequencies 3 + 2 + 1.
        assertEquals(6, accumulator.getBuiltInPartitioner(TOPIC).loadStatsRangeEnd());

        updateMetadata(2, 3);
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        // Sizes 1, 2 give frequencies 2 + 1.
        assertEquals(3, accumulator.getBuiltInPartitioner(TOPIC).loadStatsRangeEnd());

        updateMetadata(3, 3);
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        assertEquals(6, accumulator.getBuiltInPartitioner(TOPIC).loadStatsRangeEnd());
    }

    @Test
    void testStickyPartitionMovesOffAPartitionThatStartsDraining() throws Exception {
        createAccumulator(LARGE_BATCH, 0);
        updateMetadata(4, 4);
        // Choose the random number that makes partition 3 the sticky partition.
        List<PartitionInfo> available = metadata.fetch().availablePartitionsForTopic(TOPIC);
        for (int index = 0; index < available.size(); index++) {
            if (available.get(index).partition() == 3)
                random.set(index);
        }
        appendUnkeyed(10);
        assertEquals(3, selectedPartition.get());
        appendUnkeyed(10);
        assertEquals(3, selectedPartition.get(), "Small records stay on the sticky partition");

        updateMetadata(2, 4);

        for (int i = 0; i < 16; i++) {
            random.set(i);
            appendUnkeyed(10);
            assertTrue(selectedPartition.get() < 2, "Selected draining partition " + selectedPartition.get());
        }
        // The two records that were appended before the drain keep their partition.
        assertEquals(1, accumulator.getDeque(new TopicPartition(TOPIC, 3)).size());
        assertEquals(2, accumulator.getDeque(new TopicPartition(TOPIC, 3)).peekFirst().recordCount);
    }

    @Test
    void testStickyPartitionIsKeptWhenOtherPartitionsDrain() throws Exception {
        createAccumulator(LARGE_BATCH, 0);
        updateMetadata(4, 4);
        updateMetadata(1, 4);
        // Only partition 0 is active, so it is the sticky partition whatever the random number is.
        random.set(7);
        appendUnkeyed(10);
        assertEquals(0, selectedPartition.get());

        updateMetadata(4, 4);
        updateMetadata(2, 4);
        for (int i = 0; i < 8; i++) {
            random.set(i);
            appendUnkeyed(10);
            assertEquals(0, selectedPartition.get(), "A drain elsewhere must not move the sticky partition");
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3})
    void testUnkeyedAppendsOnlySelectActivePartitions(int activeCount) throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        updateMetadata(activeCount, 4);
        sequentialRandom = true;

        Set<Integer> selected = new HashSet<>();
        for (int i = 0; i < 40; i++) {
            appendUnkeyed(SMALL_BATCH);
            selected.add(selectedPartition.get());
        }

        Set<Integer> active = new HashSet<>();
        for (int partition = 0; partition < activeCount; partition++)
            active.add(partition);
        assertEquals(active, selected, "Every active partition and no draining partition must be selected");
    }

    @Test
    void testReopenedPartitionIsSelectedAgain() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(2, 4);
        sequentialRandom = true;
        Set<Integer> selected = new HashSet<>();
        for (int i = 0; i < 16; i++) {
            appendUnkeyed(SMALL_BATCH);
            selected.add(selectedPartition.get());
        }
        assertEquals(Set.of(0, 1), selected);

        // CreatePartitions reopens partition 2 only; partition 3 keeps draining.
        updateMetadata(3, 4);
        selected.clear();
        for (int i = 0; i < 24; i++) {
            appendUnkeyed(SMALL_BATCH);
            selected.add(selectedPartition.get());
        }

        assertEquals(Set.of(0, 1, 2), selected);
    }

    @Test
    void testAppendKeepsThePartitionThatWasSelectedBeforeTheDrain() throws Exception {
        createAccumulator(LARGE_BATCH, 0);
        updateMetadata(4, 4);
        // The producer selected partition 3 for a keyed record; the drain becomes visible before the append.
        updateMetadata(2, 4);

        accumulator.append(TOPIC, 3, 0L, "key".getBytes(), new byte[10], Record.EMPTY_HEADERS, callbacks, 0,
            time.milliseconds(), metadata.fetch());

        assertEquals(3, selectedPartition.get(), "A partition that was already selected is not changed");
        assertEquals(1, accumulator.getDeque(new TopicPartition(TOPIC, 3)).size());
        assertNull(accumulator.getDeque(new TopicPartition(TOPIC, 0)));
    }

    @Test
    void testReadyTreatsAQueuedDrainingPartitionAsSendable() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        appendFullBatch(3);
        updateMetadata(2, 4);

        RecordAccumulator.ReadyCheckResult result = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        // The only queued batch belongs to a draining partition. Its leader is known, so the node is ready
        // and no metadata refresh is needed.
        assertEquals(Set.of(BROKER), result.readyNodes);
        assertTrue(result.unknownLeaderTopics.isEmpty());
    }

    @Test
    void testReadyNamesOnlyTheLeaderOfTheDrainingPartition() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        appendFullBatch(3);
        updateMetadata(metadataResponse(List.of(partition(0, BROKER, false), partition(1, THIRD_BROKER, false),
            partition(2, BROKER, true), partition(3, SECOND_BROKER, true))));

        RecordAccumulator.ReadyCheckResult result = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        assertEquals(Set.of(SECOND_BROKER), result.readyNodes);
        assertTrue(result.unknownLeaderTopics.isEmpty());
    }

    @Test
    void testLeaderlessDrainingPartitionIsReportedAsUnknownLeader() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        appendFullBatch(3);
        updateMetadata(metadataResponse(List.of(partition(0, BROKER, false), partition(1, BROKER, false),
            partition(2, BROKER, true), partition(3, null, true))));

        RecordAccumulator.ReadyCheckResult result = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        // Without a leader a draining partition is handled like any leaderless partition.
        assertTrue(result.readyNodes.isEmpty());
        assertEquals(Set.of(TOPIC), result.unknownLeaderTopics);
        assertTrue(drainAll().isEmpty());
        assertEquals(1, accumulator.getDeque(new TopicPartition(TOPIC, 3)).size());
    }

    @Test
    void testDrainingPartitionLedByAnUnknownNodeIsReportedAsUnknownLeader() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        appendFullBatch(3);
        // The response names a leader whose endpoint it does not list.
        Node missing = new Node(42, "localhost", 9999);
        updateMetadata(metadataResponse(List.of(partition(0, BROKER, false), partition(1, BROKER, false),
            partition(2, BROKER, true), partition(3, missing, true))));

        RecordAccumulator.ReadyCheckResult result = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        assertTrue(result.readyNodes.isEmpty());
        assertEquals(Set.of(TOPIC), result.unknownLeaderTopics);
    }

    @Test
    void testMutedDrainingPartitionIsNeitherReadyNorDrained() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        appendFullBatch(3);
        updateMetadata(2, 4);
        TopicPartition draining = new TopicPartition(TOPIC, 3);
        // max.in.flight.requests.per.connection=1 mutes a partition while one of its batches is in flight.
        accumulator.mutePartition(draining);

        RecordAccumulator.ReadyCheckResult muted = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        assertTrue(muted.readyNodes.isEmpty());
        assertTrue(muted.unknownLeaderTopics.isEmpty(), "A muted partition with a known leader needs no refresh");
        assertTrue(drainAll().isEmpty());

        accumulator.unmutePartition(draining);
        RecordAccumulator.ReadyCheckResult unmuted = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        assertEquals(Set.of(BROKER), unmuted.readyNodes);
        assertEquals(List.of(draining), partitionsOf(drainAll()));
    }

    @Test
    void testRetriedBatchOfADrainingPartitionWaitsForItsBackoff() throws Exception {
        accumulator = newAccumulator(SMALL_BATCH, 0, 100, new RecordAccumulator.PartitionerConfig(true, 0, false, ""));
        updateMetadata(4, 4);
        appendFullBatch(3);
        updateMetadata(2, 4);
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        List<ProducerBatch> drained = drainAll();
        assertEquals(1, drained.size());
        // The write is rejected and the batch is queued again.
        accumulator.reenqueue(drained.get(0), time.milliseconds());

        RecordAccumulator.ReadyCheckResult backingOff = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        assertTrue(backingOff.readyNodes.isEmpty());
        assertTrue(backingOff.unknownLeaderTopics.isEmpty());
        assertTrue(backingOff.nextReadyCheckDelayMs > 0 && backingOff.nextReadyCheckDelayMs <= 100,
            "The sender must wake up when the backoff ends, but the delay is " + backingOff.nextReadyCheckDelayMs);
        assertTrue(drainAll().isEmpty());

        time.sleep(100);
        RecordAccumulator.ReadyCheckResult ready = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        assertEquals(Set.of(BROKER), ready.readyNodes);
        List<ProducerBatch> retried = drainAll();
        assertEquals(1, retried.size());
        assertEquals(new TopicPartition(TOPIC, 3), retried.get(0).topicPartition);
        assertEquals(1, retried.get(0).attempts());
    }

    @Test
    void testLingeringBatchOfADrainingPartitionBecomesReadyWhenTheLingerTimeHasPassed() throws Exception {
        accumulator = newAccumulator(LARGE_BATCH, 100, 0, new RecordAccumulator.PartitionerConfig(true, 0, false, ""));
        updateMetadata(4, 4);
        accumulator.append(TOPIC, 3, 0L, null, new byte[10], Record.EMPTY_HEADERS, null, 0, time.milliseconds(),
            metadata.fetch());
        updateMetadata(2, 4);

        RecordAccumulator.ReadyCheckResult lingering = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        assertTrue(lingering.readyNodes.isEmpty());
        assertEquals(100, lingering.nextReadyCheckDelayMs);
        assertTrue(lingering.unknownLeaderTopics.isEmpty());

        time.sleep(100);

        assertEquals(Set.of(BROKER), accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds()).readyNodes);
    }

    @Test
    void testFlushMakesALingeringBatchOfADrainingPartitionReady() throws Exception {
        accumulator = newAccumulator(LARGE_BATCH, 60000, 0, new RecordAccumulator.PartitionerConfig(true, 0, false, ""));
        updateMetadata(4, 4);
        accumulator.append(TOPIC, 3, 0L, null, new byte[10], Record.EMPTY_HEADERS, null, 0, time.milliseconds(),
            metadata.fetch());
        updateMetadata(2, 4);
        assertTrue(accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds()).readyNodes.isEmpty());

        // flush(), and the commit of a transaction, wait for every queued batch.
        accumulator.beginFlush();

        assertEquals(Set.of(BROKER), accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds()).readyNodes);
        assertEquals(List.of(new TopicPartition(TOPIC, 3)), partitionsOf(drainAll()));
    }

    @Test
    void testReadyDoesNotReportEmptyQueuesOfDrainingPartitions() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        appendFullBatch(3);
        completeQueuedBatches();
        updateMetadata(2, 4);

        RecordAccumulator.ReadyCheckResult result = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        // An empty queue left over from a draining partition needs neither a leader nor a metadata refresh.
        assertTrue(result.readyNodes.isEmpty());
        assertTrue(result.unknownLeaderTopics.isEmpty());
    }

    @Test
    void testDrainIncludesBatchesOfDrainingPartitions() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        appendFullBatch(0);
        appendFullBatch(1);
        appendFullBatch(2);
        appendFullBatch(3);
        updateMetadata(2, 4);
        RecordAccumulator.ReadyCheckResult result = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        List<ProducerBatch> drained = accumulator.drain(metadata.fetchMetadataSnapshot(), result.readyNodes,
            Integer.MAX_VALUE, time.milliseconds()).get(BROKER.id());

        // Every batch keeps its partition and is sent to the leader of that partition.
        assertEquals(Set.of(0, 1, 2, 3), drained.stream().map(batch -> batch.topicPartition.partition()).collect(Collectors.toSet()));
        assertEquals(4, drained.size());
        assertFalse(accumulator.hasUndrained());
    }

    @Test
    void testDrainSendsDrainingAndActivePartitionsToTheirOwnLeaders() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        for (int partition = 0; partition < 4; partition++)
            appendFullBatch(partition);
        // Each broker leads one active and one draining partition.
        updateMetadata(metadataResponse(List.of(partition(0, BROKER, false), partition(1, SECOND_BROKER, false),
            partition(2, BROKER, true), partition(3, SECOND_BROKER, true))));
        RecordAccumulator.ReadyCheckResult result = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        assertEquals(Set.of(BROKER, SECOND_BROKER), result.readyNodes);

        Map<Integer, List<ProducerBatch>> drained = accumulator.drain(metadata.fetchMetadataSnapshot(), result.readyNodes,
            Integer.MAX_VALUE, time.milliseconds());

        assertEquals(Set.of(0, 2), partitionIdsOf(drained.get(BROKER.id())));
        assertEquals(Set.of(1, 3), partitionIdsOf(drained.get(SECOND_BROKER.id())));
    }

    @Test
    void testDrainForANodeThatOnlyLeadsDrainingPartitions() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        for (int partition = 0; partition < 4; partition++)
            appendFullBatch(partition);
        updateMetadata(metadataResponse(List.of(partition(0, BROKER, false), partition(1, BROKER, false),
            partition(2, SECOND_BROKER, true), partition(3, SECOND_BROKER, true))));
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        // The cluster view has no partition for the second broker; the snapshot still knows what it leads.
        assertTrue(metadata.fetch().partitionsForNode(SECOND_BROKER.id()).isEmpty());
        Map<Integer, List<ProducerBatch>> drained = accumulator.drain(metadata.fetchMetadataSnapshot(),
            Set.of(SECOND_BROKER), Integer.MAX_VALUE, time.milliseconds());

        assertEquals(Set.of(2, 3), partitionIdsOf(drained.get(SECOND_BROKER.id())));
        assertEquals(1, accumulator.getDeque(new TopicPartition(TOPIC, 0)).size(), "Only the requested node is drained");
    }

    @Test
    void testDrainingPartitionsSpreadOverSeveralNodes() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        for (int partition = 1; partition < 4; partition++)
            appendFullBatch(partition);
        updateMetadata(metadataResponse(List.of(partition(0, BROKER, false), partition(1, BROKER, true),
            partition(2, SECOND_BROKER, true), partition(3, THIRD_BROKER, true))));
        RecordAccumulator.ReadyCheckResult result = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        assertEquals(Set.of(BROKER, SECOND_BROKER, THIRD_BROKER), result.readyNodes);
        assertTrue(result.unknownLeaderTopics.isEmpty());

        Map<Integer, List<ProducerBatch>> drained = accumulator.drain(metadata.fetchMetadataSnapshot(), result.readyNodes,
            Integer.MAX_VALUE, time.milliseconds());

        assertEquals(Set.of(1), partitionIdsOf(drained.get(BROKER.id())));
        assertEquals(Set.of(2), partitionIdsOf(drained.get(SECOND_BROKER.id())));
        assertEquals(Set.of(3), partitionIdsOf(drained.get(THIRD_BROKER.id())));
        assertFalse(accumulator.hasUndrained());
    }

    @Test
    void testDrainRotatesOverDrainingAndActivePartitionsAlike() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        for (int round = 0; round < 3; round++) {
            for (int partition = 0; partition < 4; partition++)
                appendFullBatch(partition);
        }
        updateMetadata(2, 4);
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        // A request that only has room for one batch: twelve requests empty the four queues.
        List<Integer> order = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            List<ProducerBatch> drained = accumulator.drain(metadata.fetchMetadataSnapshot(), Set.of(BROKER),
                1, time.milliseconds()).get(BROKER.id());
            assertEquals(1, drained.size());
            order.add(drained.get(0).topicPartition.partition());
        }

        // No partition is served again before every other partition had its turn, draining or not.
        for (int round = 0; round < 3; round++)
            assertEquals(Set.of(0, 1, 2, 3), new HashSet<>(order.subList(round * 4, round * 4 + 4)), "Drain order " + order);
        assertFalse(accumulator.hasUndrained());
    }

    @Test
    void testBatchOfAReopenedPartitionIsDrainedOnce() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        appendFullBatch(3);
        appendFullBatch(3);
        updateMetadata(2, 4);
        updateMetadata(4, 4);
        RecordAccumulator.ReadyCheckResult result = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        assertTrue(result.unknownLeaderTopics.isEmpty());

        // A request takes one batch per partition. A reopened partition must not be listed twice.
        List<ProducerBatch> drained = accumulator.drain(metadata.fetchMetadataSnapshot(), result.readyNodes,
            Integer.MAX_VALUE, time.milliseconds()).get(BROKER.id());

        assertEquals(1, drained.size());
        assertEquals(new TopicPartition(TOPIC, 3), drained.get(0).topicPartition);
        assertEquals(1, accumulator.getDeque(new TopicPartition(TOPIC, 3)).size());
    }

    @Test
    void testOneBatchPerDrainingPartitionAndRequest() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        appendFullBatch(3);
        appendFullBatch(3);
        appendFullBatch(3);
        updateMetadata(2, 4);
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        for (int remaining = 2; remaining >= 0; remaining--) {
            List<ProducerBatch> drained = drainAll();
            assertEquals(1, drained.size());
            assertEquals(remaining, accumulator.getDeque(new TopicPartition(TOPIC, 3)).size());
        }
        assertTrue(drainAll().isEmpty());
    }

    @Test
    void testDrainingPartitionIsDrainedWithoutAdaptivePartitioning() throws Exception {
        accumulator = newAccumulator(SMALL_BATCH, new RecordAccumulator.PartitionerConfig(false, 0, false, ""));
        updateMetadata(4, 4);
        appendFullBatch(3);
        appendFullBatch(1);
        updateMetadata(2, 4);

        RecordAccumulator.ReadyCheckResult result = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        assertEquals(Set.of(BROKER), result.readyNodes);
        assertTrue(result.unknownLeaderTopics.isEmpty());
        assertEquals(Set.of(1, 3), partitionIdsOf(drainAll()));
    }

    @Test
    void testNonEmptyQueueOfADrainingPartitionDoesNotCompleteTheWarmup() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        // Only partitions 0 and 3 have been written to; partition 3 then starts draining with two batches queued.
        appendFullBatch(0);
        appendFullBatch(3);
        appendFullBatch(3);
        updateMetadata(2, 4);

        RecordAccumulator.ReadyCheckResult result = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        // The queue of the draining partition is sent, but it does not stand in for the active partition 1,
        // which has no queue yet: the partitioner keeps choosing uniformly and reaches partition 1.
        assertEquals(Set.of(BROKER), result.readyNodes);
        sequentialRandom = true;
        Set<Integer> selected = new HashSet<>();
        for (int i = 0; i < 8; i++) {
            appendUnkeyed(SMALL_BATCH);
            selected.add(selectedPartition.get());
        }
        assertEquals(Set.of(0, 1), selected);
    }

    @Test
    void testQueueOfADrainingPartitionOnAnUnresponsiveBrokerDoesNotDistortTheLoadStats() throws Exception {
        // partitioner.availability.timeout.ms = 100
        createAccumulator(SMALL_BATCH, 100);
        updateMetadata(4, 4);
        // Queue sizes 1 and 3 for the active partitions, 5 and 7 for the partitions that will drain.
        int[] queueSizes = {1, 3, 5, 7};
        for (int partition = 0; partition < queueSizes.length; partition++) {
            for (int i = 0; i < queueSizes[partition]; i++)
                appendFullBatch(partition);
        }
        updateMetadata(metadataResponse(List.of(partition(0, BROKER, false), partition(1, BROKER, false),
            partition(2, SECOND_BROKER, true), partition(3, SECOND_BROKER, true))));
        // The broker that leads the draining partitions has been ready for 200 ms without being drained.
        accumulator.updateNodeLatencyStats(SECOND_BROKER.id(), time.milliseconds() - 200, true);
        accumulator.updateNodeLatencyStats(SECOND_BROKER.id(), time.milliseconds(), false);

        RecordAccumulator.ReadyCheckResult result = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        // The statistics hold the two active partitions, untouched: sizes 1 and 3 give frequencies 3 + 1.
        assertEquals(4, accumulator.getBuiltInPartitioner(TOPIC).loadStatsRangeEnd());
        assertEquals(Set.of(BROKER, SECOND_BROKER), result.readyNodes);
    }

    @Test
    void testLoadStatsAreUnchangedWhileTheQueueOfADrainingPartitionGrowsAndShrinks() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        appendFullBatch(0);
        appendFullBatch(1);
        appendFullBatch(1);
        appendFullBatch(1);
        for (int i = 0; i < 9; i++)
            appendFullBatch(3);
        updateMetadata(3, 4);
        // Partition 2 is active and has no queue, so there are no statistics yet.
        appendFullBatch(2);
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        // Sizes 1, 3 and 1 for the active partitions give frequencies 3 + 1 + 3.
        assertEquals(7, accumulator.getBuiltInPartitioner(TOPIC).loadStatsRangeEnd());

        // The queue of the draining partition empties batch by batch.
        for (int i = 0; i < 9; i++) {
            ProducerBatch batch = accumulator.getDeque(new TopicPartition(TOPIC, 3)).pollFirst();
            batch.complete(0, 0);
            accumulator.completeAndDeallocateBatch(batch);
            accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
            assertEquals(7, accumulator.getBuiltInPartitioner(TOPIC).loadStatsRangeEnd());
        }
    }

    @Test
    void testBatchesOfARemovedPartitionExpireAfterTheDeliveryTimeout() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        appendFullBatch(3);
        appendFullBatch(3);
        appendFullBatch(0);
        // The partition is removed while two of its batches are queued.
        updateMetadata(3, 3);
        RecordAccumulator.ReadyCheckResult result = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        List<ProducerBatch> drained = accumulator.drain(metadata.fetchMetadataSnapshot(), result.readyNodes,
            Integer.MAX_VALUE, time.milliseconds()).get(BROKER.id());
        assertEquals(1, drained.size());
        assertEquals(new TopicPartition(TOPIC, 0), drained.get(0).topicPartition);
        assertTrue(accumulator.expiredBatches(time.milliseconds()).isEmpty());

        time.sleep(60001);
        List<ProducerBatch> expired = accumulator.expiredBatches(time.milliseconds());

        assertEquals(2, expired.size());
        expired.forEach(batch -> assertEquals(new TopicPartition(TOPIC, 3), batch.topicPartition));
        assertTrue(accumulator.getDeque(new TopicPartition(TOPIC, 3)).isEmpty());
        drained.forEach(batch -> {
            batch.complete(0, 0);
            accumulator.completeAndDeallocateBatch(batch);
        });
    }

    @Test
    void testLeaderlessActivePartitionIsExcludedFromLoadStatsAfterADrain() throws Exception {
        createAccumulator(SMALL_BATCH, 0);
        updateMetadata(4, 4);
        for (int partition = 0; partition < 4; partition++)
            appendFullBatch(partition);
        appendFullBatch(1);
        // Partition 3 drains and the active partition 2 loses its leader.
        updateMetadata(metadataResponse(List.of(
            partition(0, BROKER, false), partition(1, BROKER, false), partition(2, null, false), partition(3, BROKER, true))));
        RecordAccumulator.ReadyCheckResult result = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        // The three active partitions all have queues, so the warmup is complete. Only the two with a
        // leader take part: sizes 1 and 2 give frequencies 2 + 1.
        assertEquals(3, accumulator.getBuiltInPartitioner(TOPIC).loadStatsRangeEnd());
        assertEquals(Set.of(TOPIC), result.unknownLeaderTopics);
        sequentialRandom = true;
        appendUnkeyed(SMALL_BATCH);
        Set<Integer> selected = new HashSet<>();
        for (int i = 0; i < 12; i++) {
            appendUnkeyed(SMALL_BATCH);
            selected.add(selectedPartition.get());
        }
        assertEquals(Set.of(0, 1), selected);
    }

    @Test
    void testPartitionOnAnUnresponsiveBrokerIsExcludedFromLoadStatsAfterADrain() throws Exception {
        // partitioner.availability.timeout.ms = 100
        createAccumulator(SMALL_BATCH, 100);
        List<MetadataResponse.PartitionMetadata> partitions = List.of(
            partition(0, BROKER, false), partition(1, SECOND_BROKER, false), partition(2, BROKER, true),
            partition(3, SECOND_BROKER, true));
        updateMetadata(4, 4);
        for (int partition = 0; partition < 4; partition++)
            appendFullBatch(partition);
        updateMetadata(metadataResponse(partitions));
        // The second broker has been ready to receive data for 200 ms without being drained.
        accumulator.updateNodeLatencyStats(SECOND_BROKER.id(), time.milliseconds() - 200, true);
        accumulator.updateNodeLatencyStats(SECOND_BROKER.id(), time.milliseconds(), false);
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        sequentialRandom = true;
        appendUnkeyed(SMALL_BATCH);

        for (int i = 0; i < 10; i++) {
            appendUnkeyed(SMALL_BATCH);
            assertEquals(0, selectedPartition.get(),
                "Neither the partition on the unresponsive broker nor a draining partition may be selected");
        }
    }

    @Test
    void testUniformPartitioningIgnoresDrainingPartitionsWithoutAdaptivePartitioning() throws Exception {
        accumulator = newAccumulator(SMALL_BATCH, new RecordAccumulator.PartitionerConfig(false, 0, false, ""));
        updateMetadata(4, 4);
        for (int partition = 0; partition < 4; partition++)
            appendFullBatch(partition);
        updateMetadata(2, 4);
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        sequentialRandom = true;

        Set<Integer> selected = new HashSet<>();
        for (int i = 0; i < 16; i++) {
            appendUnkeyed(SMALL_BATCH);
            selected.add(selectedPartition.get());
        }

        assertEquals(Set.of(0, 1), selected);
    }

    /**
     * The accumulator of buffer.memory.allocation.strategy=incremental selects partitions in its own append
     * method, so the selection rules are checked for both implementations.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBothAccumulatorsOnlySelectActivePartitions(boolean chunked) throws Exception {
        accumulator = newAccumulator(LARGE_BATCH, 0, 0, new RecordAccumulator.PartitionerConfig(true, 0, false, ""), chunked);
        updateMetadata(4, 4);
        updateMetadata(2, 4);
        sequentialRandom = true;

        Set<Integer> selected = new HashSet<>();
        for (int i = 0; i < 24; i++) {
            // A record of a whole batch size makes the partitioner switch after every append.
            appendUnkeyed(LARGE_BATCH);
            selected.add(selectedPartition.get());
        }

        assertEquals(Set.of(0, 1), selected);
        assertNull(accumulator.getDeque(new TopicPartition(TOPIC, 2)));
        assertNull(accumulator.getDeque(new TopicPartition(TOPIC, 3)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBothAccumulatorsMoveTheStickyPartitionOffADrainingPartition(boolean chunked) throws Exception {
        accumulator = newAccumulator(LARGE_BATCH, 0, 0, new RecordAccumulator.PartitionerConfig(true, 0, false, ""), chunked);
        updateMetadata(4, 4);
        List<PartitionInfo> available = metadata.fetch().availablePartitionsForTopic(TOPIC);
        for (int index = 0; index < available.size(); index++) {
            if (available.get(index).partition() == 3)
                random.set(index);
        }
        appendUnkeyed(10);
        assertEquals(3, selectedPartition.get());

        updateMetadata(2, 4);
        for (int i = 0; i < 8; i++) {
            random.set(i);
            appendUnkeyed(10);
            assertTrue(selectedPartition.get() < 2, "Selected draining partition " + selectedPartition.get());
        }

        // The record that was appended before the drain keeps its partition and is still sent.
        assertEquals(1, accumulator.getDeque(new TopicPartition(TOPIC, 3)).size());
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        assertTrue(partitionIdsOf(drainAll()).contains(3));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBothAccumulatorsDrainBatchesOfDrainingPartitions(boolean chunked) throws Exception {
        accumulator = newAccumulator(LARGE_BATCH, 0, 0, new RecordAccumulator.PartitionerConfig(true, 0, false, ""), chunked);
        updateMetadata(4, 4);
        for (int partition = 0; partition < 4; partition++) {
            accumulator.append(TOPIC, partition, 0L, null, new byte[100], Record.EMPTY_HEADERS, null, 0,
                time.milliseconds(), metadata.fetch());
        }
        updateMetadata(2, 4);

        RecordAccumulator.ReadyCheckResult result = accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());

        assertEquals(Set.of(BROKER), result.readyNodes);
        assertTrue(result.unknownLeaderTopics.isEmpty());
        assertEquals(Set.of(0, 1, 2, 3), partitionIdsOf(drainAll()));
        assertFalse(accumulator.hasUndrained());
    }

    private void createAccumulator(int batchSize, long partitionAvailabilityTimeoutMs) {
        accumulator = newAccumulator(batchSize,
            new RecordAccumulator.PartitionerConfig(true, partitionAvailabilityTimeoutMs, false, ""));
    }

    private RecordAccumulator newAccumulator(int batchSize, RecordAccumulator.PartitionerConfig partitionerConfig) {
        return newAccumulator(batchSize, 0, 0, partitionerConfig);
    }

    private RecordAccumulator newAccumulator(int batchSize, int lingerMs, long retryBackoffMs,
                                             RecordAccumulator.PartitionerConfig partitionerConfig) {
        return newAccumulator(batchSize, lingerMs, retryBackoffMs, partitionerConfig, false);
    }

    private RecordAccumulator newAccumulator(int batchSize, int lingerMs, long retryBackoffMs,
                                             RecordAccumulator.PartitionerConfig partitionerConfig, boolean chunked) {
        metadata.add(TOPIC, time.milliseconds());
        if (chunked) {
            return new ChunkedRecordAccumulator(logContext, batchSize, Compression.NONE,
                lingerMs, retryBackoffMs, retryBackoffMs, 60000, partitionerConfig,
                metrics, "producer-metrics", time, null,
                new BufferPool(8 * 1024 * 1024, ChunkedRecordAccumulator.CHUNK_SIZE, metrics, time, "producer-buffer-metrics",
                    BufferPool.AllocationMode.INCREMENTAL)) {
                @Override
                BuiltInPartitioner createBuiltInPartitioner(LogContext context, String topic,
                                                           int stickyBatchSize, boolean rackAware, String rack) {
                    return controlledPartitioner(context, topic, stickyBatchSize, rackAware, rack);
                }
            };
        }
        return new RecordAccumulator(logContext, batchSize, Compression.NONE,
            lingerMs, retryBackoffMs, retryBackoffMs, 60000, partitionerConfig,
            metrics, "producer-metrics", time, null,
            new BufferPool(8 * 1024 * 1024, batchSize, metrics, time, "producer-buffer-metrics")) {
            @Override
            BuiltInPartitioner createBuiltInPartitioner(LogContext context, String topic,
                                                       int stickyBatchSize, boolean rackAware, String rack) {
                return controlledPartitioner(context, topic, stickyBatchSize, rackAware, rack);
            }
        };
    }

    private BuiltInPartitioner controlledPartitioner(LogContext context, String topic, int stickyBatchSize,
                                                     boolean rackAware, String rack) {
        return new BuiltInPartitioner(context, topic, stickyBatchSize, rackAware, rack) {
            @Override
            int randomPartition() {
                return sequentialRandom ? random.getAndIncrement() : random.get();
            }
        };
    }

    /**
     * Append a record with an explicit partition that fills a whole batch of {@link #SMALL_BATCH} bytes.
     */
    private void appendFullBatch(int partition) throws InterruptedException {
        accumulator.append(TOPIC, partition, 0L, null, new byte[SMALL_BATCH], Record.EMPTY_HEADERS,
            null, MAX_BLOCK_MS, time.milliseconds(), metadata.fetch());
    }

    /**
     * Append a record without a partition, and record the partition that the built-in partitioner selects.
     */
    private void appendUnkeyed(int valueSize) throws InterruptedException {
        accumulator.append(TOPIC, RecordMetadata.UNKNOWN_PARTITION, 0L, null, new byte[valueSize],
            Record.EMPTY_HEADERS, callbacks, MAX_BLOCK_MS, time.milliseconds(), metadata.fetch());
    }

    private void completeQueuedBatches() {
        accumulator.ready(metadata.fetchMetadataSnapshot(), time.milliseconds());
        drainAll().forEach(batch -> {
            batch.complete(0, 0);
            accumulator.completeAndDeallocateBatch(batch);
        });
    }

    /**
     * Drain one request for every broker and return the batches of all of them.
     */
    private List<ProducerBatch> drainAll() {
        List<ProducerBatch> drained = new ArrayList<>();
        accumulator.drain(metadata.fetchMetadataSnapshot(), Set.of(BROKER, SECOND_BROKER, THIRD_BROKER),
            Integer.MAX_VALUE, time.milliseconds()).values().forEach(drained::addAll);
        return drained;
    }

    private static List<TopicPartition> partitionsOf(List<ProducerBatch> batches) {
        return batches.stream().map(batch -> batch.topicPartition).collect(Collectors.toList());
    }

    private static Set<Integer> partitionIdsOf(List<ProducerBatch> batches) {
        return batches.stream().map(batch -> batch.topicPartition.partition()).collect(Collectors.toSet());
    }

    private void updateMetadata(int activeCount, int retainedCount) {
        List<MetadataResponse.PartitionMetadata> partitions = new ArrayList<>();
        for (int partition = 0; partition < retainedCount; partition++)
            partitions.add(partition(partition, BROKER, partition >= activeCount));
        updateMetadata(metadataResponse(partitions));
    }

    private void updateMetadata(MetadataResponse response) {
        metadata.updateWithCurrentRequestVersion(response, false, time.milliseconds());
    }

    private MetadataResponse.PartitionMetadata partition(int partition, Node leader, boolean draining) {
        return new MetadataResponse.PartitionMetadata(Errors.NONE, new TopicPartition(TOPIC, partition),
            leader == null ? Optional.empty() : Optional.of(leader.id()), Optional.of(leaderEpoch),
            List.of(BROKER.id(), SECOND_BROKER.id()), List.of(BROKER.id(), SECOND_BROKER.id()), List.of(), draining);
    }

    private MetadataResponse metadataResponse(List<MetadataResponse.PartitionMetadata> partitions) {
        leaderEpoch++;
        return RequestTestUtils.metadataResponse(List.of(BROKER, SECOND_BROKER, THIRD_BROKER), "review-cluster", 0, List.of(
            new MetadataResponse.TopicMetadata(Errors.NONE, TOPIC, TOPIC_ID, false, partitions,
                MetadataResponse.AUTHORIZED_OPERATIONS_OMITTED)));
    }
}
