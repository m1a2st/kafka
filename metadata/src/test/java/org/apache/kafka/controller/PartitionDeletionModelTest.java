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
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData;
import org.apache.kafka.common.message.CreatePartitionsRequestData.CreatePartitionsTopic;
import org.apache.kafka.common.message.CreateTopicsRequestData;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopic;
import org.apache.kafka.common.message.DeletePartitionsRequestData.DeletePartitionsTopic;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RemovePartitionRecord;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.controller.ReplicationControlManagerTest.ReplicationControlTestContext;
import org.apache.kafka.image.TopicImage;
import org.apache.kafka.image.TopicsDelta;
import org.apache.kafka.image.TopicsImage;
import org.apache.kafka.image.writer.ImageWriterOptions;
import org.apache.kafka.image.writer.RecordListWriter;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.RecordTestUtils;
import org.apache.kafka.server.common.ApiMessageAndVersion;

import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.IntStream;

import static org.apache.kafka.controller.ControllerRequestContextUtil.anonymousContextFor;
import static org.apache.kafka.metadata.LeaderConstants.NO_LEADER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Drives the controller through long random sequences of partition deletion, forcing, expansion, leader
 * confirmation, broker failure, removal and snapshot loading, and checks every step against a model that is simple
 * enough to be obviously right. The records that the controller writes are also applied to a metadata image, in
 * batches of random size, and the image is checked against the same model.
 */
@Timeout(300)
class PartitionDeletionModelTest {
    private static final long EXPIRED = 1L;
    private static final long NOT_EXPIRED = Long.MAX_VALUE;
    private static final int STEPS = 300;

    /**
     * What the model knows about one partition. Leaders and epochs are not modelled: they are read from the
     * controller, which is free to change them whenever a broker fails or returns.
     */
    private static final class ModelPartition {
        boolean draining = false;
        boolean forced = false;
        boolean expired = false;
        // The partition epoch at which its leader confirmed the drain, or -1.
        int confirmedPartitionEpoch = -1;
        final int startLeaderEpoch;

        ModelPartition(int startLeaderEpoch) {
            this.startLeaderEpoch = startLeaderEpoch;
        }

        void stopDraining() {
            draining = false;
            forced = false;
            expired = false;
            confirmedPartitionEpoch = -1;
        }
    }

    private static final class ModelTopic {
        final String name;
        final Uuid id;
        final List<ModelPartition> partitions = new ArrayList<>();
        // One more than the highest partition ID that has ever existed.
        int highWatermark = 0;
        // The leader epoch at which a recreated partition ID starts.
        int recreationLeaderEpoch = 0;

        ModelTopic(String name, Uuid id, int numPartitions) {
            this.name = name;
            this.id = id;
            for (int i = 0; i < numPartitions; i++) {
                partitions.add(new ModelPartition(0));
            }
            highWatermark = numPartitions;
        }

        int activeCount() {
            return (int) partitions.stream().filter(partition -> !partition.draining).count();
        }
    }

    private final Random random = new Random();
    private final List<String> history = new ArrayList<>();
    private final Map<Uuid, ModelTopic> topics = new LinkedHashMap<>();
    private ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
    private TopicsImage image = TopicsImage.EMPTY;
    private final List<ApiMessageAndVersion> pendingImageRecords = new ArrayList<>();
    // How often each interesting thing happened, to show that the random walk reaches it.
    private final Map<String, Integer> reached = new TreeMap<>();

    private void reached(String what) {
        reached.merge(what, 1, Integer::sum);
    }

    static IntStream seeds() {
        return IntStream.range(0, 100);
    }

    private String describe(String what) {
        return what + " (" + history.get(0) + ")\nlast steps:\n  " +
            String.join("\n  ", history.subList(Math.max(1, history.size() - 25), history.size()));
    }

    /**
     * Apply records to the controller, and remember them for the image.
     */
    private void commit(List<ApiMessageAndVersion> records) {
        ctx.replay(records);
        pendingImageRecords.addAll(records);
    }

    private PartitionRegistration registration(ModelTopic topic, int partitionId) {
        return ctx.replicationControl.getPartition(topic.id, partitionId);
    }

    private void createTopic(String name, int numPartitions) {
        CreateTopicsRequestData request = new CreateTopicsRequestData();
        request.topics().add(new CreatableTopic()
            .setName(name).setNumPartitions(numPartitions).setReplicationFactor((short) 2));
        var result = ctx.replicationControl.createTopics(anonymousContextFor(ApiKeys.CREATE_TOPICS), request, Set.of(name), false);
        assertEquals(Errors.NONE.code(), result.response().topics().find(name).errorCode());
        commit(result.records());
        Uuid id = result.response().topics().find(name).topicId();
        topics.put(id, new ModelTopic(name, id, numPartitions));
    }

    private void deletePartitions(ModelTopic topic, int count, boolean force, boolean expired) {
        history.add("deletePartitions " + topic.name + " to " + count + (force ? " force" : "") + (expired ? " expired" : " not-expired"));
        int size = topic.partitions.size();
        Errors expected = Errors.NONE;
        if (count <= 0 || count >= size) {
            expected = Errors.INVALID_DELETE_PARTITION_COUNT;
        } else if (!force && topic.partitions.subList(count, size).stream().anyMatch(partition -> partition.draining)) {
            expected = Errors.PARTITION_OPERATION_IN_PROGRESS;
        }
        long before = System.currentTimeMillis();
        var result = ctx.replicationControl.deletePartitions(anonymousContextFor(ApiKeys.DELETE_PARTITIONS),
            List.of(new DeletePartitionsTopic().setName(topic.name).setCount(count).setForce(force)));
        long after = System.currentTimeMillis();
        assertEquals(expected, Errors.forCode(result.response().get(0).errorCode()), describe("deletePartitions"));
        if (expected != Errors.NONE) {
            assertTrue(result.records().isEmpty(), describe("A rejected deletion wrote records"));
            return;
        }
        List<Integer> expectedIds = new ArrayList<>();
        for (int id = count; id < size; id++) {
            if (!topic.partitions.get(id).forced) {
                expectedIds.add(id);
            }
        }
        List<Integer> actualIds = new ArrayList<>();
        for (ApiMessageAndVersion record : result.records()) {
            PartitionDrainingRecord draining = (PartitionDrainingRecord) record.message();
            actualIds.add(draining.partitionId());
            assertEquals(force, draining.force(), describe("force flag of " + draining));
            assertEquals(-1, draining.confirmedPartitionEpoch(), describe("A new drain record carried a confirmation"));
            startOrUpgradeDrain(topic.partitions.get(draining.partitionId()), draining, expired, before, after);
        }
        assertEquals(expectedIds, actualIds, describe("partitions with drain records"));
        reached(force ? "forced deletion accepted" : "deletion accepted");
        commit(result.records());
    }

    /**
     * Check the deadline of a drain record and bring the model up to date with it.
     */
    private void startOrUpgradeDrain(ModelPartition partition, PartitionDrainingRecord draining, boolean expired,
                                     long before, long after) {
        if (partition.draining) {
            // A drain that is already under way keeps the deadline that it started with.
            assertEquals(partition.expired ? EXPIRED : NOT_EXPIRED, draining.deadlineMs(), describe("deadline of " + draining));
        } else {
            assertTrue(draining.deadlineMs() >= before + TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_DEFAULT &&
                draining.deadlineMs() <= after + TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_DEFAULT, describe("deadline of " + draining));
            // Replace the wall-clock deadline by one that the test controls.
            draining.setDeadlineMs(expired ? EXPIRED : NOT_EXPIRED);
            partition.expired = expired;
        }
        partition.draining = true;
        partition.forced = draining.force();
        partition.confirmedPartitionEpoch = -1;
    }

    private void createPartitions(ModelTopic topic, int count) {
        history.add("createPartitions " + topic.name + " to " + count);
        int size = topic.partitions.size();
        var result = ctx.replicationControl.createPartitions(anonymousContextFor(ApiKeys.CREATE_PARTITIONS),
            List.of(new CreatePartitionsTopic().setName(topic.name).setCount(count).setAssignments(null)));
        Errors expected = count <= topic.activeCount() ? Errors.INVALID_PARTITIONS : Errors.NONE;
        assertEquals(expected, Errors.forCode(result.response().get(0).errorCode()),
            describe("createPartitions: " + result.response().get(0).errorMessage()));
        if (expected != Errors.NONE) {
            assertTrue(result.records().isEmpty(), describe("A rejected expansion wrote records"));
            return;
        }
        List<Integer> reopened = new ArrayList<>();
        List<Integer> created = new ArrayList<>();
        for (ApiMessageAndVersion record : result.records()) {
            if (record.message() instanceof PartitionDrainingRecord draining) {
                assertEquals(-1L, draining.deadlineMs(), describe("An expansion wrote a drain record that is not a cancellation"));
                reopened.add(draining.partitionId());
                reached("partition reopened");
                topic.partitions.get(draining.partitionId()).stopDraining();
            } else {
                PartitionRecord partition = (PartitionRecord) record.message();
                created.add(partition.partitionId());
                // An ID that existed before comes back above every leader epoch that the removed partitions reached.
                int expectedStart = partition.partitionId() < topic.highWatermark ? topic.recreationLeaderEpoch : 0;
                assertEquals(expectedStart, partition.startLeaderEpoch(), describe("start leader epoch of " + partition));
                assertEquals(expectedStart, partition.leaderEpoch(), describe("leader epoch of " + partition));
                reached(expectedStart > 0 ? "partition ID recreated" : "new partition ID created");
                topic.partitions.add(new ModelPartition(expectedStart));
            }
        }
        List<Integer> expectedReopened = new ArrayList<>();
        for (int id = 0; id < Math.min(count, size); id++) {
            if (!reopened.contains(id) && topic.partitions.get(id).draining) {
                expectedReopened.add(id);
            }
        }
        assertEquals(List.of(), expectedReopened, describe("draining partitions below the new count that were not reopened"));
        assertEquals(IntStream.range(size, Math.max(size, count)).boxed().toList(), created, describe("created partition IDs"));
        topic.highWatermark = Math.max(topic.highWatermark, count);
        commit(result.records());
    }

    private void confirm(ModelTopic topic, int partitionId) {
        PartitionRegistration registration = registration(topic, partitionId);
        if (registration.leader == NO_LEADER) {
            return;
        }
        ModelPartition partition = topic.partitions.get(partitionId);
        history.add("confirm " + topic.name + "-" + partitionId + " from broker " + registration.leader + " at partition epoch " +
            registration.partitionEpoch);
        ConfirmPartitionDrainRequestData request = new ConfirmPartitionDrainRequestData()
            .setBrokerId(registration.leader).setBrokerEpoch(ctx.currentBrokerEpoch(registration.leader));
        request.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(topic.id).setPartitions(List.of(
            new ConfirmPartitionDrainRequestData.PartitionData().setPartitionIndex(partitionId)
                .setLeaderEpoch(registration.leaderEpoch).setPartitionEpoch(registration.partitionEpoch).setMetadataOffset(100L))));
        var result = ctx.replicationControl.confirmPartitionDrain(request);
        Errors error = Errors.forCode(result.response().topics().get(0).partitions().get(0).errorCode());
        assertEquals(partition.draining ? Errors.NONE : Errors.INVALID_REQUEST, error, describe("confirmation"));
        if (!partition.draining || partition.confirmedPartitionEpoch == registration.partitionEpoch) {
            assertTrue(result.records().isEmpty(), describe("A confirmation that changes nothing wrote records"));
            return;
        }
        assertEquals(1, result.records().size(), describe("records of a confirmation"));
        PartitionDrainingRecord record = (PartitionDrainingRecord) result.records().get(0).message();
        assertEquals(partition.forced, record.force(), describe("A confirmation changed the force flag"));
        assertEquals(partition.expired ? EXPIRED : NOT_EXPIRED, record.deadlineMs(), describe("A confirmation changed the deadline"));
        partition.confirmedPartitionEpoch = registration.partitionEpoch;
        reached(partition.forced ? "forced drain confirmed" : "drain confirmed");
        commit(result.records());
    }

    /**
     * The partitions that the model says are removable now, for each topic from the tail downward.
     */
    private Map<Uuid, List<Integer>> removablePartitions() {
        Map<Uuid, List<Integer>> removable = new LinkedHashMap<>();
        for (ModelTopic topic : topics.values()) {
            List<Integer> ids = new ArrayList<>();
            for (int id = topic.partitions.size() - 1; id >= 0; id--) {
                ModelPartition partition = topic.partitions.get(id);
                PartitionRegistration registration = registration(topic, id);
                boolean safe = partition.forced ||
                    registration.leader != NO_LEADER && partition.confirmedPartitionEpoch == registration.partitionEpoch;
                if (!partition.draining || !partition.expired || !safe) {
                    if (partition.draining && partition.expired && partition.confirmedPartitionEpoch >= 0) {
                        reached("expired drain held back by a void confirmation or a missing leader");
                    }
                    break;
                }
                ids.add(id);
            }
            if (!ids.isEmpty()) {
                removable.put(topic.id, ids);
            }
        }
        return removable;
    }

    /**
     * Ask the controller what it would remove, check it against the model, and optionally let it happen.
     */
    private void checkRemoval(boolean apply) {
        Map<Uuid, List<Integer>> expected = removablePartitions();
        var result = ctx.replicationControl.maybeRemoveExpiredDrainingPartitions();
        Map<Uuid, List<Integer>> actual = new LinkedHashMap<>();
        for (ApiMessageAndVersion record : result.records()) {
            RemovePartitionRecord removal = (RemovePartitionRecord) record.message();
            actual.computeIfAbsent(removal.topicId(), id -> new ArrayList<>()).add(removal.partitionId());
        }
        assertEquals(expected, new LinkedHashMap<>(sortedByModel(actual)), describe("partitions that the controller would remove"));
        if (!apply || result.records().isEmpty()) {
            return;
        }
        history.add("remove " + expected.values());
        for (Map.Entry<Uuid, List<Integer>> entry : expected.entrySet()) {
            ModelTopic topic = topics.get(entry.getKey());
            for (int id : entry.getValue()) {
                reached(topic.partitions.get(id).forced ? "forced partition removed" : "confirmed partition removed");
                topic.recreationLeaderEpoch = Math.max(topic.recreationLeaderEpoch, registration(topic, id).leaderEpoch + 1);
                topic.partitions.remove(id);
            }
        }
        commit(result.records());
    }

    private Map<Uuid, List<Integer>> sortedByModel(Map<Uuid, List<Integer>> removals) {
        Map<Uuid, List<Integer>> sorted = new LinkedHashMap<>();
        topics.keySet().forEach(id -> {
            if (removals.containsKey(id)) {
                sorted.put(id, removals.get(id));
            }
        });
        return sorted;
    }

    private void changeFencedBrokers(Set<Integer> fenced) {
        history.add("fenced brokers become " + fenced);
        ctx.fenceBrokers(fenced);
        // Fencing and unfencing change leaders and in-sync replicas through ordinary partition change records.
        // The test context applies them to the controller without handing them back, so the image is given the
        // resulting registrations instead.
        rebuildImageFromController();
    }

    /**
     * Rebuild the image from what the controller and the model hold. Used where the test context applies
     * records to the controller without handing them back.
     */
    private void rebuildImageFromController() {
        TopicsImage rebuilt = TopicsImage.EMPTY;
        for (ModelTopic topic : topics.values()) {
            rebuilt = rebuilt.including(expectedImage(topic));
        }
        image = rebuilt;
    }

    private TopicImage expectedImage(ModelTopic topic) {
        Map<Integer, PartitionRegistration> partitions = new LinkedHashMap<>();
        Map<Integer, Long> deadlines = new LinkedHashMap<>();
        Set<Integer> forced = new HashSet<>();
        Map<Integer, Integer> confirmed = new LinkedHashMap<>();
        for (int id = 0; id < topic.partitions.size(); id++) {
            ModelPartition partition = topic.partitions.get(id);
            partitions.put(id, registration(topic, id));
            if (partition.draining) {
                deadlines.put(id, partition.expired ? EXPIRED : NOT_EXPIRED);
                if (partition.forced) {
                    forced.add(id);
                }
                if (partition.confirmedPartitionEpoch >= 0) {
                    confirmed.put(id, partition.confirmedPartitionEpoch);
                }
            }
        }
        return new TopicImage(topic.name, topic.id, partitions, deadlines, topic.highWatermark, forced,
            topic.recreationLeaderEpoch, confirmed);
    }

    /**
     * Apply the records written since the last flush to the image as one delta, and check the image.
     */
    private void flushImage() {
        if (!pendingImageRecords.isEmpty()) {
            TopicsDelta delta = new TopicsDelta(image);
            RecordTestUtils.replayAll(delta, pendingImageRecords);
            history.add("image applies " + pendingImageRecords.size() + " record(s) as one delta");
            pendingImageRecords.clear();
            image = delta.apply();
        }
        for (ModelTopic topic : topics.values()) {
            TopicImage actual = image.getTopic(topic.id);
            TopicImage expected = expectedImage(topic);
            assertEquals(expected.partitions(), actual.partitions(), describe("partitions of " + topic.name + " in the image"));
            assertEquals(expected.drainingPartitionDeadlines(), actual.drainingPartitionDeadlines(),
                describe("draining partitions of " + topic.name + " in the image"));
            assertEquals(expected.forcedDrainingPartitions(), actual.forcedDrainingPartitions(),
                describe("forced partitions of " + topic.name + " in the image"));
            assertEquals(expected.partitionIdHighWatermark(), actual.partitionIdHighWatermark(),
                describe("partition ID high watermark of " + topic.name + " in the image"));
            assertEquals(expected.recreationLeaderEpoch(), actual.recreationLeaderEpoch(),
                describe("recreation leader epoch of " + topic.name + " in the image"));
            for (int id = 0; id < topic.partitions.size(); id++) {
                ModelPartition partition = topic.partitions.get(id);
                boolean confirmed = partition.draining && partition.confirmedPartitionEpoch == registration(topic, id).partitionEpoch;
                assertEquals(confirmed, actual.isDrainConfirmed(id), describe("confirmation of " + topic.name + "-" + id + " in the image"));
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
        Set<Integer> fenced = ctx.fencedBrokerIds();
        RecordListWriter writer = new RecordListWriter();
        image.write(writer, new ImageWriterOptions.Builder(ctx.featureControl.metadataVersionOrThrow()).build());
        ReplicationControlTestContext restored = new ReplicationControlTestContext.Builder().build();
        restored.registerBrokers(0, 1, 2);
        for (int brokerId = 0; brokerId < 3; brokerId++) {
            if (!fenced.contains(brokerId)) {
                restored.unfenceBrokers(brokerId);
            }
        }
        restored.replay(writer.records());
        ctx = restored;
    }

    /**
     * The structural invariants that hold whatever happened.
     */
    private void checkInvariants() {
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
                assertTrue(partition.draining || !tail, describe(topic.name + "-" + id + " is active above a draining partition"));
                tail |= partition.draining;
                assertEquals(partition.startLeaderEpoch, registration.startLeaderEpoch, describe("start leader epoch of " + topic.name + "-" + id));
                assertTrue(registration.leaderEpoch >= registration.startLeaderEpoch, describe("leader epoch of " + topic.name + "-" + id));
            }
        }
    }

    private void step() {
        List<ModelTopic> all = new ArrayList<>(topics.values());
        ModelTopic topic = all.get(random.nextInt(all.size()));
        int size = topic.partitions.size();
        switch (random.nextInt(12)) {
            case 0, 1, 2 -> deletePartitions(topic, random.nextInt(size + 2), random.nextInt(3) == 0, random.nextInt(4) != 0);
            case 3, 4 -> createPartitions(topic, random.nextInt(Math.min(size + 3, 9)) + 1);
            case 5, 6, 7 -> confirm(topic, random.nextInt(size));
            case 8 -> {
                Set<Integer> fenced = new TreeSet<>();
                // Broker 0 stays up, so that new partitions can always be placed.
                for (int brokerId = 1; brokerId < 3; brokerId++) {
                    if (random.nextInt(3) == 0) {
                        fenced.add(brokerId);
                    }
                }
                flushImage();
                changeFencedBrokers(fenced);
            }
            case 9, 10 -> checkRemoval(true);
            default -> restoreFromSnapshot();
        }
    }

    @ParameterizedTest
    @MethodSource("seeds")
    void testRandomLifecyclesAgreeWithTheModel(int seedValue) {
        random.setSeed(seedValue);
        history.add("seed " + seedValue);
        ctx.registerBrokers(0, 1, 2);
        ctx.unfenceBrokers(0, 1, 2);
        createTopic("foo", 5);
        createTopic("bar", 3);
        for (int i = 0; i < STEPS; i++) {
            step();
            checkInvariants();
            // Whatever just happened, the controller and the model must agree on what could be removed now.
            checkRemoval(false);
            if (random.nextInt(3) == 0) {
                flushImage();
            }
        }
        flushImage();
        restoreFromSnapshot();
        checkInvariants();
        checkRemoval(false);
        System.out.println("REACHED seed " + seedValue + " " + reached);
        // A walk that never removed or recreated anything would prove nothing.
        assertTrue(reached.containsKey("confirmed partition removed") || reached.containsKey("forced partition removed"),
            describe("The random walk never removed a partition: " + reached));
    }
}
