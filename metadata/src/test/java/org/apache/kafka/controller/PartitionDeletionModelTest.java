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

package org.apache.kafka.controller;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData.PartitionData;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RemovePartitionRecord;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.image.TopicImage;
import org.apache.kafka.image.TopicsDelta;
import org.apache.kafka.image.TopicsImage;
import org.apache.kafka.image.writer.ImageWriterOptions;
import org.apache.kafka.image.writer.RecordListWriter;
import org.apache.kafka.metadata.PartitionDrain;
import org.apache.kafka.metadata.PartitionDrain.State;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.RecordTestUtils;
import org.apache.kafka.metadata.RemovedPartition;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.common.MetadataVersion;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;

import static org.apache.kafka.controller.ControllerRequestContextUtil.anonymousContextFor;
import static org.apache.kafka.metadata.LeaderConstants.NO_LEADER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Drives the controller through long random sequences of partition deletion, expansion, leader confirmation,
 * final offset reports, periodic checks, clock changes, configuration changes, broker failure, topic deletion,
 * rollback of uncommitted records and snapshot loading, and checks every step against a model that is simple
 * enough to be obviously right. The records that the controller writes are also applied to a metadata image,
 * in batches of random size, and the image is checked against the same model.
 */
@Timeout(600)
class PartitionDeletionModelTest {
    private static final int STEPS = 300;
    private static final long[] INTERVALS = {0L, 1_000L, 60_000L, 600_000L};
    private static final long[] CLOCK_STEPS = {1L, 500L, 2_000L, 61_000L, 700_000L, 4_000_000L};

    /**
     * What the model knows about the drain of one partition.
     */
    private static final class ModelDrain {
        long deadlineMs;
        long writeFenceMs;
        boolean writesFenced;
        // The partition epoch at which its leader confirmed the drain, or -1.
        int confirmedPartitionEpoch = -1;
        boolean sealed;
        long finalOffset = -1L;

        ModelDrain copy() {
            ModelDrain copy = new ModelDrain();
            copy.deadlineMs = deadlineMs;
            copy.writeFenceMs = writeFenceMs;
            copy.writesFenced = writesFenced;
            copy.confirmedPartitionEpoch = confirmedPartitionEpoch;
            copy.sealed = sealed;
            copy.finalOffset = finalOffset;
            return copy;
        }

        PartitionDrain toDrain() {
            return new PartitionDrain(deadlineMs, writeFenceMs, writesFenced, confirmedPartitionEpoch, sealed, finalOffset);
        }
    }

    /**
     * What the model knows about one partition. Leaders and epochs are not modelled: they are read from the
     * controller, which is free to change them whenever a broker fails or returns.
     */
    private static final class ModelPartition {
        ModelDrain drain;
        final int startLeaderEpoch;
        final long startOffset;

        ModelPartition(int startLeaderEpoch, long startOffset) {
            this.startLeaderEpoch = startLeaderEpoch;
            this.startOffset = startOffset;
        }

        ModelPartition copy() {
            ModelPartition copy = new ModelPartition(startLeaderEpoch, startOffset);
            copy.drain = drain == null ? null : drain.copy();
            return copy;
        }
    }

    private static final class ModelTopic {
        final String name;
        final Uuid id;
        final List<ModelPartition> partitions = new ArrayList<>();
        // Where each removed partition ID ended, for the IDs that have not been created again.
        final Map<Integer, RemovedPartition> removed = new TreeMap<>();
        long graceMs = TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_DEFAULT;
        long timeoutMs = TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_DEFAULT;

        ModelTopic(String name, Uuid id) {
            this.name = name;
            this.id = id;
        }

        int activeCount() {
            return (int) partitions.stream().filter(partition -> partition.drain == null).count();
        }

        ModelTopic copy() {
            ModelTopic copy = new ModelTopic(name, id);
            partitions.forEach(partition -> copy.partitions.add(partition.copy()));
            copy.removed.putAll(removed);
            copy.graceMs = graceMs;
            copy.timeoutMs = timeoutMs;
            return copy;
        }
    }

    // How often each interesting thing happened in any of the walks, to show that the random walks reach it.
    private static final Map<String, Integer> REACHED = new ConcurrentHashMap<>();

    private final Random random = new Random();
    private final List<String> history = new ArrayList<>();
    private Map<Uuid, ModelTopic> topics = new LinkedHashMap<>();
    private PartitionDrainTestContext drains = new PartitionDrainTestContext();
    private TopicsImage image = TopicsImage.EMPTY;
    // The number of replayed records that have been applied to the image.
    private int imageRecords = 0;
    private int topicCounter = 0;
    private long nextSnapshotEpoch = 1_000L;

    private static void reached(String what) {
        REACHED.merge(what, 1, Integer::sum);
    }

    static IntStream seeds() {
        return IntStream.range(0, 100);
    }

    private String describe(String what) {
        return what + " (" + history.get(0) + ")\nlast steps:\n  " +
            String.join("\n  ", history.subList(Math.max(1, history.size() - 30), history.size()));
    }

    private static long saturatedAdd(long a, long b) {
        return a > Long.MAX_VALUE - b ? Long.MAX_VALUE : a + b;
    }

    private PartitionRegistration registration(ModelTopic topic, int partitionId) {
        return drains.partition(topic.id, partitionId);
    }

    // ---- operations

    private void createTopic(int numPartitions) {
        String name = "topic" + topicCounter++;
        history.add("createTopic " + name + " with " + numPartitions + " partition(s)");
        Uuid id = drains.ctx.createTestTopic(name, numPartitions, (short) 2, Errors.NONE.code()).topicId();
        ModelTopic topic = new ModelTopic(name, id);
        for (int i = 0; i < numPartitions; i++) {
            topic.partitions.add(new ModelPartition(0, 0L));
        }
        topics.put(id, topic);
        // Start with short intervals, so that a walk has a chance to see a drain through.
        setIntervals(topic, 1_000L, 60_000L);
    }

    private void setIntervals(ModelTopic topic, long graceMs, long timeoutMs) {
        history.add("configure " + topic.name + " grace=" + graceMs + " timeout=" + timeoutMs);
        drains.setTopicConfig(topic.name, TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, Long.toString(graceMs));
        drains.setTopicConfig(topic.name, TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, Long.toString(timeoutMs));
        topic.graceMs = graceMs;
        topic.timeoutMs = timeoutMs;
    }

    private void deleteTopic(ModelTopic topic) {
        history.add("deleteTopic " + topic.name);
        if (topic.partitions.stream().anyMatch(partition -> partition.drain != null)) {
            reached("topic deleted during a drain");
        }
        drains.ctx.deleteTopic(anonymousContextFor(ApiKeys.DELETE_TOPICS), topic.id);
        topics.remove(topic.id);
        for (int id = 0; id < 12; id++) {
            assertNull(drains.partition(topic.id, id), describe("partition of a deleted topic"));
            assertNull(drains.drain(topic.id, id), describe("drain of a deleted topic"));
            assertNull(drains.removed(topic.id, id), describe("removed entry of a deleted topic"));
        }
    }

    private void deletePartitions(ModelTopic topic, int count) {
        history.add("deletePartitions " + topic.name + " to " + count + " at " + drains.now());
        int size = topic.partitions.size();
        int active = topic.activeCount();
        Errors expected = count <= 0 || count >= size || count > active ? Errors.INVALID_PARTITIONS : Errors.NONE;
        long now = drains.now();
        var result = drains.deletePartitionsResult(PartitionDrainTestContext.topic(topic.name, count));
        assertEquals(expected, Errors.forCode(result.response().get(0).errorCode()), describe("deletePartitions"));
        if (expected != Errors.NONE) {
            assertTrue(result.records().isEmpty(), describe("A rejected deletion wrote records"));
            return;
        }
        List<PartitionDrainingRecord> expectedRecords = new ArrayList<>();
        for (int id = count; id < active; id++) {
            ModelDrain drain = new ModelDrain();
            drain.writeFenceMs = saturatedAdd(now, topic.graceMs);
            drain.deadlineMs = saturatedAdd(drain.writeFenceMs, topic.timeoutMs);
            drain.writesFenced = topic.graceMs == 0;
            topic.partitions.get(id).drain = drain;
            expectedRecords.add(drain.toDrain().toRecord(topic.id, id));
        }
        assertEquals(expectedRecords, result.records().stream().map(ApiMessageAndVersion::message).toList(),
            describe("drain records"));
        if (expectedRecords.isEmpty()) {
            reached("repeated deletion request");
        } else {
            reached(active < size ? "drain extended" : "drain started");
        }
        drains.replay(result.records());
    }

    private void createPartitions(ModelTopic topic, int count, boolean reopenOnly) {
        history.add("createPartitions " + topic.name + " to " + count + (reopenOnly ? " (reopen only)" : ""));
        int size = topic.partitions.size();
        Errors expected = Errors.NONE;
        if (count <= topic.activeCount()) {
            expected = Errors.INVALID_PARTITIONS;
        } else if (reopenOnly && count > size) {
            expected = Errors.INVALID_REPLICA_ASSIGNMENT;
            if (!topic.removed.isEmpty()) {
                reached("reopen-only request refused because of a removed ID");
            }
        }
        var result = drains.createPartitionsResult(topic.name, count, reopenOnly ? List.of() : null);
        assertEquals(expected, Errors.forCode(result.response().get(0).errorCode()),
            describe("createPartitions: " + result.response().get(0).errorMessage()));
        if (expected != Errors.NONE) {
            assertTrue(result.records().isEmpty(), describe("A rejected expansion wrote records"));
            return;
        }
        List<String> expectedRecords = reopen(topic, Math.min(count, size));
        expectedRecords.addAll(create(topic, count));
        assertEquals(expectedRecords, PartitionDrainTestContext.describe(result.records()), describe("records of an expansion"));
        for (ApiMessageAndVersion record : result.records()) {
            if (record.message() instanceof PartitionRecord partition) {
                ModelPartition expectedPartition = topic.partitions.get(partition.partitionId());
                assertEquals(expectedPartition.startLeaderEpoch, partition.startLeaderEpoch(), describe("start leader epoch of " + partition));
                assertEquals(expectedPartition.startLeaderEpoch, partition.leaderEpoch(), describe("leader epoch of " + partition));
                assertEquals(expectedPartition.startOffset, partition.startOffset(), describe("start offset of " + partition));
            }
        }
        drains.replay(result.records());
    }

    /**
     * Cancel the drains of the partitions below the given ID in the model, and describe the records for it.
     */
    private List<String> reopen(ModelTopic topic, int endId) {
        List<String> records = new ArrayList<>();
        for (int id = 0; id < endId; id++) {
            ModelDrain drain = topic.partitions.get(id).drain;
            if (drain != null) {
                records.add("cancel " + id);
                reached("reopened from " + drain.toDrain().state(registration(topic, id).partitionEpoch));
                topic.partitions.get(id).drain = null;
            }
        }
        return records;
    }

    /**
     * Add partitions to the model up to the given count, and describe the records for it.
     */
    private List<String> create(ModelTopic topic, int count) {
        List<String> records = new ArrayList<>();
        for (int id = topic.partitions.size(); id < count; id++) {
            records.add("create " + id);
            RemovedPartition removed = topic.removed.remove(id);
            // An ID that was removed continues after the removed data; an ID that never existed starts at zero.
            int startLeaderEpoch = removed == null ? 0 : removed.finalLeaderEpoch() + 1;
            long startOffset = removed == null ? 0L : removed.finalOffset();
            topic.partitions.add(new ModelPartition(startLeaderEpoch, startOffset));
            reached(removed == null ? "new partition ID created" : "partition ID recreated");
        }
        return records;
    }

    /**
     * Remove what the model says can be removed once a final offset has been recorded: sealed partitions with a
     * final offset, from the highest ID down. Returns the descriptions of the removal records.
     */
    private List<String> removeTail(ModelTopic topic) {
        List<String> removals = new ArrayList<>();
        for (int id = topic.partitions.size() - 1; id >= 0; id--) {
            ModelDrain drain = topic.partitions.get(id).drain;
            if (drain == null || !drain.sealed || drain.finalOffset < 0) {
                break;
            }
            removals.add("remove " + id + "@" + drain.finalOffset);
            topic.removed.put(id, new RemovedPartition(drain.finalOffset, registration(topic, id).leaderEpoch));
            topic.partitions.remove(id);
            reached("partition removed");
        }
        return removals;
    }

    private void report(ModelTopic topic, int partitionId, boolean finalOffset) {
        PartitionRegistration registration = registration(topic, partitionId);
        ModelDrain drain = topic.partitions.get(partitionId).drain;
        long logEndOffset = finalOffset ? topic.partitions.get(partitionId).startOffset + random.nextInt(1000) : -1L;
        int brokerId = registration.leader == NO_LEADER ? registration.replicas[0] : registration.leader;
        history.add((finalOffset ? "final offset " + logEndOffset + " of " : "confirm ") + topic.name + "-" + partitionId +
            " from broker " + brokerId + " at partition epoch " + registration.partitionEpoch);
        PartitionData data = drains.report(topic.id, partitionId).setLogEndOffset(logEndOffset);

        Errors expected = Errors.NONE;
        List<String> expectedRecords = List.of();
        if (registration.leader == NO_LEADER) {
            expected = Errors.INVALID_REQUEST;
            if (drain != null) {
                reached("report for a draining partition without a leader refused");
            }
        } else if (drain == null || (finalOffset ? !drain.sealed : !drain.writesFenced)) {
            expected = Errors.INVALID_REQUEST;
        } else if (finalOffset) {
            expectedRecords = recordFinalOffset(topic, partitionId, logEndOffset);
        } else {
            expectedRecords = recordConfirmation(drain, partitionId, registration.partitionEpoch);
        }
        var result = drains.replication.confirmPartitionDrain(drains.request(brokerId, Map.of(topic.id, List.of(data))));
        assertEquals(expected, Errors.forCode(result.response().topics().get(0).partitions().get(0).errorCode()), describe("report"));
        assertEquals(expectedRecords, PartitionDrainTestContext.describe(result.records()), describe("records of a report"));
        drains.replay(result.records());
    }

    /**
     * Record a confirmation of a fenced partition in the model, and describe the records for it.
     */
    private List<String> recordConfirmation(ModelDrain drain, int partitionId, int partitionEpoch) {
        // A sealed partition needs no confirmation any more, and a confirmation is recorded once per epoch.
        if (drain.sealed || drain.confirmedPartitionEpoch == partitionEpoch) {
            return List.of();
        }
        reached(drain.confirmedPartitionEpoch == -1 ? "drain confirmed" : "confirmation renewed");
        drain.confirmedPartitionEpoch = partitionEpoch;
        return List.of("confirm " + partitionId + "@" + partitionEpoch);
    }

    /**
     * Record the final offset of a sealed partition in the model, and describe the records for it.
     */
    private List<String> recordFinalOffset(ModelTopic topic, int partitionId, long logEndOffset) {
        ModelDrain drain = topic.partitions.get(partitionId).drain;
        if (drain.finalOffset >= 0) {
            // A recorded final offset stays valid.
            return List.of();
        }
        drain.finalOffset = logEndOffset;
        List<String> records = new ArrayList<>();
        records.add("final " + partitionId + "@" + logEndOffset);
        reached("final offset recorded");
        List<String> removals = removeTail(topic);
        if (removals.isEmpty()) {
            reached("final offset recorded below a partition that is not removable");
        }
        records.addAll(removals);
        return records;
    }

    /**
     * Fence the partitions of the topic whose grace period has ended in the model. Returns their IDs and adds
     * the descriptions of the records to the list.
     */
    private Set<Integer> fenceDue(ModelTopic topic, long now, List<String> records) {
        Set<Integer> fencedNow = new TreeSet<>();
        for (int id = 0; id < topic.partitions.size(); id++) {
            ModelDrain drain = topic.partitions.get(id).drain;
            if (drain != null && !drain.writesFenced && now >= drain.writeFenceMs) {
                // A fence that is recorded late moves the deadline by the same amount.
                long delayMs = now - drain.writeFenceMs;
                if (delayMs > 0) {
                    reached("late write fence");
                }
                drain.deadlineMs = saturatedAdd(drain.deadlineMs, delayMs);
                drain.writeFenceMs = now;
                drain.writesFenced = true;
                fencedNow.add(id);
                records.add("fence " + id);
                reached("writes fenced");
            }
        }
        return fencedNow;
    }

    /**
     * Whether the model says that a fenced partition which is past its deadline can be sealed.
     */
    private boolean canSeal(ModelDrain drain, PartitionRegistration registration) {
        if (registration.leader != NO_LEADER && drain.confirmedPartitionEpoch == registration.partitionEpoch) {
            return true;
        }
        reached(drain.confirmedPartitionEpoch >= 0 ?
            "seal held back by a void confirmation or a missing leader" : "seal held back by a missing confirmation");
        return false;
    }

    /**
     * What the model says the periodic check writes for a topic now.
     */
    private List<String> expectedCheck(ModelTopic topic, long now) {
        List<String> records = new ArrayList<>();
        Set<Integer> fencedNow = fenceDue(topic, now, records);
        boolean higherIdsRemoved = true;
        List<Integer> removedIds = new ArrayList<>();
        for (int id = topic.partitions.size() - 1; id >= 0; id--) {
            ModelDrain drain = topic.partitions.get(id).drain;
            if (drain == null || fencedNow.contains(id) || !drain.writesFenced || now < drain.deadlineMs) {
                break;
            }
            PartitionRegistration registration = registration(topic, id);
            if (!drain.sealed) {
                if (!canSeal(drain, registration)) {
                    break;
                }
                drain.sealed = true;
                records.add("seal " + id);
                reached("partition sealed");
                higherIdsRemoved = false;
            } else if (drain.finalOffset < 0) {
                higherIdsRemoved = false;
            } else if (higherIdsRemoved) {
                records.add("remove " + id + "@" + drain.finalOffset);
                topic.removed.put(id, new RemovedPartition(drain.finalOffset, registration.leaderEpoch));
                removedIds.add(id);
                reached("partition removed by the periodic check");
            }
        }
        removedIds.forEach(id -> topic.partitions.remove((int) id));
        return records;
    }

    private void check() {
        long now = drains.now();
        history.add("periodic check at " + now);
        Map<Uuid, List<String>> expected = new LinkedHashMap<>();
        for (ModelTopic topic : topics.values()) {
            List<String> records = expectedCheck(topic, now);
            if (!records.isEmpty()) {
                expected.put(topic.id, records);
            }
        }
        var result = drains.replication.maybeAdvancePartitionDrains();
        Map<Uuid, List<String>> actual = new LinkedHashMap<>();
        for (ApiMessageAndVersion record : result.records()) {
            Uuid topicId = record.message() instanceof PartitionDrainingRecord draining ?
                draining.topicId() : ((RemovePartitionRecord) record.message()).topicId();
            actual.computeIfAbsent(topicId, id -> new ArrayList<>()).add(PartitionDrainTestContext.describe(record));
        }
        assertEquals(new TreeMap<>(expected), new TreeMap<>(actual), describe("records of the periodic check"));
        drains.replay(result.records());
    }

    private void changeFencedBrokers(Set<Integer> fenced) {
        history.add("fenced brokers become " + fenced);
        drains.ctx.fenceBrokers(fenced);
    }

    // ---- the metadata image

    /**
     * Apply the records that the controller has replayed since the last flush to the image as one delta.
     */
    private void flushImage() {
        List<ApiMessageAndVersion> records = drains.ctx.replayedRecords();
        if (imageRecords < records.size()) {
            TopicsDelta delta = new TopicsDelta(image);
            RecordTestUtils.replayAll(delta, records.subList(imageRecords, records.size()));
            history.add("image applies " + (records.size() - imageRecords) + " record(s) as one delta");
            imageRecords = records.size();
            image = delta.apply();
        }
        assertEquals(topics.keySet(), image.topicsById().keySet(), describe("topics in the image"));
        for (ModelTopic topic : topics.values()) {
            TopicImage actual = image.getTopic(topic.id);
            Map<Integer, PartitionRegistration> partitions = new TreeMap<>();
            Map<Integer, PartitionDrain> expectedDrains = new TreeMap<>();
            for (int id = 0; id < topic.partitions.size(); id++) {
                partitions.put(id, registration(topic, id));
                ModelDrain drain = topic.partitions.get(id).drain;
                if (drain != null) {
                    expectedDrains.put(id, drain.toDrain());
                }
            }
            assertEquals(partitions, new TreeMap<>(actual.partitions()), describe("partitions of " + topic.name + " in the image"));
            assertEquals(expectedDrains, new TreeMap<>(actual.drains()), describe("drains of " + topic.name + " in the image"));
            assertEquals(topic.removed, new TreeMap<>(actual.removedPartitions()), describe("removed partitions of " + topic.name + " in the image"));
            assertEquals(topic.activeCount(), actual.activePartitionCount(), describe("active count of " + topic.name + " in the image"));
            for (int id = 0; id < topic.partitions.size(); id++) {
                assertEquals(drains.state(topic.id, id), actual.drainState(id), describe("drain state of " + topic.name + "-" + id + " in the image"));
            }
        }
    }

    /**
     * Replace the controller by one that starts from a snapshot of the image.
     */
    private void restoreFromSnapshot() {
        flushImage();
        history.add("controller restarts from a snapshot");
        reached("snapshot loaded");
        Set<Integer> fenced = drains.ctx.fencedBrokerIds();
        RecordListWriter writer = new RecordListWriter();
        image.write(writer, new ImageWriterOptions.Builder(MetadataVersion.IBP_4_5_IV2).build());
        PartitionDrainTestContext restored = new PartitionDrainTestContext.Builder().setTime(drains.time).build();
        restored.replay(writer.records());
        // The topic configurations are not part of the topics image.
        for (ModelTopic topic : topics.values()) {
            restored.setTopicConfig(topic.name, TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, Long.toString(topic.graceMs));
            restored.setTopicConfig(topic.name, TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, Long.toString(topic.timeoutMs));
        }
        if (!fenced.isEmpty()) {
            restored.ctx.fenceBrokers(fenced);
        }
        drains = restored;
        image = TopicsImage.EMPTY;
        imageRecords = 0;
    }

    // ---- invariants

    /**
     * What holds whatever happened: the controller and the model agree on everything that the model knows.
     */
    private void checkInvariants() {
        long now = drains.now();
        int pending = 0;
        for (ModelTopic topic : topics.values()) {
            int size = topic.partitions.size();
            assertTrue(size >= 1, describe("A topic lost all of its partitions"));
            assertNull(registration(topic, size), describe("The controller has a partition beyond the model's"));
            boolean tail = false;
            for (int id = 0; id < size; id++) {
                PartitionRegistration registration = registration(topic, id);
                assertNotNull(registration, describe(topic.name + "-" + id + " is missing: partition IDs are not contiguous"));
                ModelPartition partition = topic.partitions.get(id);
                // Draining partitions always form the tail of the topic.
                assertTrue(partition.drain != null || !tail, describe(topic.name + "-" + id + " is active above a draining partition"));
                tail |= partition.drain != null;
                assertEquals(partition.drain == null ? null : partition.drain.toDrain(), drains.drain(topic.id, id),
                    describe("drain of " + topic.name + "-" + id));
                assertEquals(partition.startLeaderEpoch, registration.startLeaderEpoch, describe("start leader epoch of " + topic.name + "-" + id));
                assertEquals(partition.startOffset, registration.startOffset, describe("start offset of " + topic.name + "-" + id));
                assertTrue(registration.leaderEpoch >= registration.startLeaderEpoch, describe("leader epoch of " + topic.name + "-" + id));
                assertNull(drains.removed(topic.id, id), describe(topic.name + "-" + id + " is retained and listed as removed"));
                if (partition.drain != null && partition.drain.writesFenced && now >= partition.drain.deadlineMs) {
                    pending++;
                }
                State state = drains.state(topic.id, id);
                if (state != State.NOT_DRAINING) {
                    reached("state " + state);
                }
            }
            for (int id = size; id < size + 10; id++) {
                assertEquals(topic.removed.get(id), drains.removed(topic.id, id), describe("removed entry of " + topic.name + "-" + id));
                assertNull(drains.drain(topic.id, id), describe("drain of the absent partition " + topic.name + "-" + id));
            }
        }
        assertEquals(pending, drains.replication.numPendingDrainRemovals(), describe("pending removals"));
    }

    // ---- the walk

    private ModelTopic randomTopic() {
        List<ModelTopic> all = new ArrayList<>(topics.values());
        return all.get(random.nextInt(all.size()));
    }

    /**
     * A partition for the next report. A walk that picked partitions blindly would rarely see a drain through,
     * so most of the time this is the partition whose report takes its topic furthest.
     */
    private int partitionToReport(ModelTopic topic, boolean finalOffset) {
        int size = topic.partitions.size();
        List<Integer> waiting = new ArrayList<>();
        for (int id = size - 1; id >= 0 && topic.partitions.get(id).drain != null; id--) {
            ModelDrain drain = topic.partitions.get(id).drain;
            if (finalOffset ?
                    drain.sealed && drain.finalOffset < 0 :
                    drain.writesFenced && !drain.sealed && drain.confirmedPartitionEpoch != registration(topic, id).partitionEpoch) {
                waiting.add(id);
            }
        }
        int choice = random.nextInt(8);
        if (waiting.isEmpty() || choice == 0) {
            return random.nextInt(size);
        } else if (choice <= 2) {
            // Any of them: a lower partition that reports before a higher one has to wait for it.
            return waiting.get(random.nextInt(waiting.size()));
        } else {
            // The highest partition that is waiting for this kind of report.
            return waiting.get(0);
        }
    }

    /**
     * A step that changes only what the controller keeps in its timeline data structures and what the model
     * tracks, so that it can be rolled back.
     */
    private void revertibleStep() {
        ModelTopic topic = randomTopic();
        int size = topic.partitions.size();
        switch (random.nextInt(20)) {
            case 0, 1 -> deletePartitions(topic, random.nextInt(size + 2));
            case 2 -> createPartitions(topic, random.nextInt(Math.min(size + 3, 9)) + 1, random.nextInt(3) == 0);
            case 3, 4, 5, 6 -> report(topic, partitionToReport(topic, false), false);
            case 7, 8, 9, 10 -> report(topic, partitionToReport(topic, true), true);
            case 11, 12, 13, 14 -> check();
            case 15, 16, 17, 18 -> {
                long stepMs = CLOCK_STEPS[random.nextInt(CLOCK_STEPS.length)];
                history.add("clock advances by " + stepMs);
                drains.time.sleep(stepMs);
            }
            default -> setIntervals(topic, INTERVALS[random.nextInt(INTERVALS.length)], INTERVALS[random.nextInt(INTERVALS.length)]);
        }
    }

    /**
     * Take an in-memory snapshot, run a few steps, and roll them back, as a controller does with the records
     * that were not committed when it lost leadership.
     */
    private void rollbackWindow() {
        flushImage();
        long epoch = nextSnapshotEpoch++;
        history.add("in-memory snapshot " + epoch);
        drains.ctx.snapshotRegistry.idempotentCreateSnapshot(epoch);
        Map<Uuid, ModelTopic> savedTopics = new LinkedHashMap<>();
        topics.forEach((id, topic) -> savedTopics.put(id, topic.copy()));
        int savedRecords = drains.ctx.replayedRecords().size();
        TopicsImage savedImage = image;

        int steps = 1 + random.nextInt(6);
        for (int i = 0; i < steps; i++) {
            revertibleStep();
            checkInvariants();
        }

        history.add("revert to in-memory snapshot " + epoch);
        reached("uncommitted records rolled back");
        drains.ctx.snapshotRegistry.revertToSnapshot(epoch);
        drains.ctx.snapshotRegistry.deleteSnapshot(epoch);
        topics = savedTopics;
        List<ApiMessageAndVersion> records = drains.ctx.replayedRecords();
        records.subList(savedRecords, records.size()).clear();
        image = savedImage;
        imageRecords = savedRecords;
    }

    private void step() {
        switch (random.nextInt(40)) {
            case 0 -> {
                Set<Integer> fenced = new TreeSet<>();
                // Broker 0 stays up, so that new partitions can always be placed.
                for (int brokerId = 1; brokerId < 3; brokerId++) {
                    if (random.nextInt(3) == 0) {
                        fenced.add(brokerId);
                    }
                }
                changeFencedBrokers(fenced);
            }
            case 1 -> restoreFromSnapshot();
            case 2 -> rollbackWindow();
            case 3 -> {
                if (random.nextInt(3) == 0) {
                    deleteTopic(randomTopic());
                    createTopic(2 + random.nextInt(4));
                }
            }
            default -> revertibleStep();
        }
    }

    @ParameterizedTest
    @MethodSource("seeds")
    void testRandomLifecyclesAgreeWithTheModel(int seedValue) {
        random.setSeed(seedValue);
        history.add("seed " + seedValue);
        createTopic(5);
        createTopic(3);
        for (int i = 0; i < STEPS; i++) {
            step();
            checkInvariants();
            if (random.nextInt(3) == 0) {
                flushImage();
            }
        }
        flushImage();
        restoreFromSnapshot();
        checkInvariants();
        flushImage();
        // Whatever happened, the controller and the model agree on what the next periodic check does.
        check();
        checkInvariants();
    }

    @AfterAll
    static void checkThatTheWalksReachedEverything() {
        // A set of walks that never removed or recreated anything would prove nothing.
        for (String what : List.of(
                "drain started", "drain extended", "repeated deletion request",
                "writes fenced", "late write fence", "drain confirmed", "confirmation renewed",
                "report for a draining partition without a leader refused",
                "partition sealed", "seal held back by a missing confirmation",
                "seal held back by a void confirmation or a missing leader",
                "final offset recorded", "final offset recorded below a partition that is not removable",
                "partition removed", "partition ID recreated", "new partition ID created",
                "reopened from WRITE_GRACE", "reopened from WRITES_FENCED", "reopened from CONFIRMED",
                "reopened from SEALED", "reopened from READY_FOR_REMOVAL",
                "state WRITE_GRACE", "state WRITES_FENCED", "state CONFIRMED", "state SEALED", "state READY_FOR_REMOVAL",
                "topic deleted during a drain", "snapshot loaded", "uncommitted records rolled back",
                "reopen-only request refused because of a removed ID")) {
            assertTrue(REACHED.containsKey(what), "The random walks never reached: " + what + ". Reached: " + new TreeMap<>(REACHED));
        }
    }
}
