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
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData;
import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData.PartitionData;
import org.apache.kafka.common.message.ConfirmPartitionDrainResponseData;
import org.apache.kafka.common.message.CreatePartitionsRequestData.CreatePartitionsAssignment;
import org.apache.kafka.common.message.CreatePartitionsRequestData.CreatePartitionsTopic;
import org.apache.kafka.common.message.CreatePartitionsResponseData.CreatePartitionsTopicResult;
import org.apache.kafka.common.message.DeletePartitionsRequestData.DeletePartitionsTopic;
import org.apache.kafka.common.message.DeletePartitionsResponseData.DeletePartitionsTopicResult;
import org.apache.kafka.common.metadata.ConfigRecord;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RemovePartitionRecord;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.image.TopicImage;
import org.apache.kafka.image.TopicsDelta;
import org.apache.kafka.image.TopicsImage;
import org.apache.kafka.metadata.FakeKafkaConfigSchema;
import org.apache.kafka.metadata.KafkaConfigSchema;
import org.apache.kafka.metadata.PartitionDrain;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.RecordTestUtils;
import org.apache.kafka.metadata.RemovedPartition;
import org.apache.kafka.raft.KRaftConfigs;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.server.config.ConfigSynonym;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.apache.kafka.controller.ControllerRequestContextUtil.anonymousContextFor;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Drives the partition drain lifecycle of a {@link ReplicationControlManager} with a clock that only the test
 * moves: start a drain, let the periodic check fence and seal, confirm as the leader, report the final offset.
 * Every record is replayed at the next metadata offset, and everything that was replayed is kept, so that the
 * metadata image which brokers build from the same records can be compared with the controller's state.
 */
final class PartitionDrainTestContext {
    static final long GRACE_MS = TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_DEFAULT;
    static final long TIMEOUT_MS = TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_DEFAULT;
    static final String LOG_CLEANUP_POLICY_CONFIG = "log.cleanup.policy";

    /**
     * A config schema that knows the configurations which partition deletion reads, each with its broker-level
     * default: the two drain intervals have a default of the same name, cleanup.policy has log.cleanup.policy.
     */
    static KafkaConfigSchema configSchema() {
        Map<ConfigResource.Type, ConfigDef> configs = new HashMap<>();
        configs.put(ConfigResource.Type.TOPIC, new ConfigDef(FakeKafkaConfigSchema.CONFIGS.get(ConfigResource.Type.TOPIC))
            .define(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, ConfigDef.Type.LONG,
                TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_DEFAULT, ConfigDef.Range.atLeast(0), ConfigDef.Importance.MEDIUM, "")
            .define(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, ConfigDef.Type.LONG,
                TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_DEFAULT, ConfigDef.Range.atLeast(0), ConfigDef.Importance.MEDIUM, "")
            .define(TopicConfig.CLEANUP_POLICY_CONFIG, ConfigDef.Type.LIST,
                TopicConfig.CLEANUP_POLICY_DELETE, ConfigDef.Importance.MEDIUM, ""));
        configs.put(ConfigResource.Type.BROKER, new ConfigDef(FakeKafkaConfigSchema.CONFIGS.get(ConfigResource.Type.BROKER))
            .define(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, ConfigDef.Type.LONG,
                TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_DEFAULT, ConfigDef.Range.atLeast(0), ConfigDef.Importance.MEDIUM, "")
            .define(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, ConfigDef.Type.LONG,
                TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_DEFAULT, ConfigDef.Range.atLeast(0), ConfigDef.Importance.MEDIUM, "")
            .define(LOG_CLEANUP_POLICY_CONFIG, ConfigDef.Type.LIST,
                TopicConfig.CLEANUP_POLICY_DELETE, ConfigDef.Importance.MEDIUM, ""));
        Map<String, List<ConfigSynonym>> synonyms = new HashMap<>(FakeKafkaConfigSchema.SYNONYMS);
        synonyms.put(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG,
            List.of(new ConfigSynonym(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG)));
        synonyms.put(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG,
            List.of(new ConfigSynonym(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG)));
        synonyms.put(TopicConfig.CLEANUP_POLICY_CONFIG, List.of(new ConfigSynonym(LOG_CLEANUP_POLICY_CONFIG)));
        return new KafkaConfigSchema(configs, synonyms);
    }

    static final class Builder {
        private MetadataVersion metadataVersion = MetadataVersion.latestTesting();
        private int maxRecordsPerBatch = KRaftConfigs.CONTROLLER_MAX_RECORDS_PER_BATCH_DEFAULT;
        private final Map<String, Object> staticConfig = new HashMap<>();
        private MockTime time = new MockTime(0, 1_000_000L, 0L);
        private Integer[] brokers = {0, 1, 2};
        private boolean elrEnabled = false;

        Builder setMetadataVersion(MetadataVersion metadataVersion) {
            this.metadataVersion = metadataVersion;
            return this;
        }

        Builder setMaxRecordsPerBatch(int maxRecordsPerBatch) {
            this.maxRecordsPerBatch = maxRecordsPerBatch;
            return this;
        }

        Builder setStaticConfig(String name, Object value) {
            this.staticConfig.put(name, value);
            return this;
        }

        Builder setTime(MockTime time) {
            this.time = time;
            return this;
        }

        Builder setBrokers(Integer... brokers) {
            this.brokers = brokers;
            return this;
        }

        Builder setElrEnabled(boolean elrEnabled) {
            this.elrEnabled = elrEnabled;
            return this;
        }

        PartitionDrainTestContext build() {
            ReplicationControlTestContext.Builder builder = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setMaxRecordsPerBatch(maxRecordsPerBatch)
                .setMockTime(time)
                .setIsElrEnabled(elrEnabled)
                .setConfigSchema(configSchema());
            staticConfig.forEach(builder::setStaticConfig);
            ReplicationControlTestContext ctx = builder.build();
            ctx.registerBrokers(brokers);
            ctx.unfenceBrokers(brokers);
            return new PartitionDrainTestContext(ctx);
        }
    }

    final ReplicationControlTestContext ctx;
    final ReplicationControlManager replication;
    final MockTime time;
    /**
     * The records that the last request or periodic check through this context wrote.
     */
    private List<ApiMessageAndVersion> lastRecords = List.of();

    PartitionDrainTestContext() {
        this(new Builder().build().ctx);
    }

    PartitionDrainTestContext(ReplicationControlTestContext ctx) {
        this.ctx = ctx;
        this.replication = ctx.replicationControl;
        this.time = ctx.time;
    }

    // ---- clock

    long now() {
        return time.milliseconds();
    }

    void sleepUntil(long timeMs) {
        long remaining = timeMs - now();
        if (remaining > 0) {
            time.sleep(remaining);
        }
    }

    // ---- topics and configuration

    /**
     * Create a topic whose partitions all have the given replicas, the first of which leads.
     */
    Uuid createTopic(String name, int numPartitions, int... replicas) {
        return createTopic(name, numPartitions, Map.of(), replicas);
    }

    Uuid createTopic(String name, int numPartitions, Map<String, String> configs, int... replicas) {
        int[][] assignment = new int[numPartitions][];
        for (int i = 0; i < numPartitions; i++) {
            assignment[i] = replicas;
        }
        return ctx.createTestTopic(name, assignment, configs, Errors.NONE.code()).topicId();
    }

    /**
     * Create a topic whose two drain intervals are both zero: its drains are fenced by the accepting record and
     * their deadline is the time of acceptance.
     */
    Uuid createImmediateTopic(String name, int numPartitions, int... replicas) {
        return createTopic(name, numPartitions, Map.of(
            TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0",
            TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0"), replicas);
    }

    void setTopicConfig(String topic, String name, String value) {
        ctx.alterTopicConfig(topic, name, value);
    }

    /**
     * Set a dynamic configuration of a node, or the dynamic cluster-wide default when the node is empty.
     */
    void setNodeConfig(String node, String name, String value) {
        ctx.replay(List.of(new ApiMessageAndVersion(new ConfigRecord()
            .setResourceType(ConfigResource.Type.BROKER.id())
            .setResourceName(node)
            .setName(name)
            .setValue(value), (short) 0)));
    }

    // ---- state

    PartitionRegistration partition(Uuid topicId, int partitionId) {
        return replication.getPartition(topicId, partitionId);
    }

    PartitionDrain drain(Uuid topicId, int partitionId) {
        return replication.getPartitionDrain(topicId, partitionId);
    }

    RemovedPartition removed(Uuid topicId, int partitionId) {
        return replication.getRemovedPartition(topicId, partitionId);
    }

    /**
     * The step of the drain that the partition has reached, as a describe response would report it.
     */
    PartitionDrain.State state(Uuid topicId, int partitionId) {
        PartitionDrain drain = drain(topicId, partitionId);
        PartitionRegistration partition = partition(topicId, partitionId);
        return drain == null || partition == null ? PartitionDrain.State.NOT_DRAINING : drain.state(partition.partitionEpoch);
    }

    /**
     * The state of every retained partition of the topic, by ascending partition ID.
     */
    List<PartitionDrain.State> states(Uuid topicId) {
        List<PartitionDrain.State> states = new ArrayList<>();
        for (int id = 0; partition(topicId, id) != null; id++) {
            states.add(state(topicId, id));
        }
        return states;
    }

    int retainedCount(Uuid topicId) {
        return states(topicId).size();
    }

    List<Integer> drainingIds(Uuid topicId) {
        List<Integer> ids = new ArrayList<>();
        for (int id = 0; partition(topicId, id) != null; id++) {
            if (drain(topicId, id) != null) {
                ids.add(id);
            }
        }
        return ids;
    }

    // ---- DeletePartitions

    ControllerResult<List<DeletePartitionsTopicResult>> deletePartitionsResult(DeletePartitionsTopic... topics) {
        return replication.deletePartitions(anonymousContextFor(ApiKeys.DELETE_PARTITIONS), List.of(topics));
    }

    static DeletePartitionsTopic topic(String name, int count) {
        return new DeletePartitionsTopic().setName(name).setCount(count);
    }

    /**
     * Send a DeletePartitions request that must succeed, and apply its records.
     *
     * @return the drain records that the request wrote, in the order in which the controller wrote them.
     */
    List<PartitionDrainingRecord> deletePartitions(String name, int count) {
        return deletePartitions(topic(name, count));
    }

    List<PartitionDrainingRecord> deletePartitions(DeletePartitionsTopic topic) {
        var result = deletePartitionsResult(topic);
        assertEquals(Errors.NONE, Errors.forCode(result.response().get(0).errorCode()), result.response().get(0).errorMessage());
        replay(result.records());
        return result.records().stream().map(record -> (PartitionDrainingRecord) record.message()).toList();
    }

    /**
     * Send a DeletePartitions request that must fail without writing a record, and return its error.
     */
    Errors deletePartitionsError(String name, int count) {
        return deletePartitionsError(topic(name, count));
    }

    Errors deletePartitionsError(DeletePartitionsTopic topic) {
        var result = deletePartitionsResult(topic);
        Errors error = Errors.forCode(result.response().get(0).errorCode());
        assertNotEquals(Errors.NONE, error);
        assertTrue(result.records().isEmpty(), "A rejected deletion must not write records");
        return error;
    }

    // ---- CreatePartitions

    ControllerResult<List<CreatePartitionsTopicResult>> createPartitionsResult(String name, int count, List<List<Integer>> assignments) {
        CreatePartitionsTopic topic = new CreatePartitionsTopic().setName(name).setCount(count);
        if (assignments == null) {
            topic.setAssignments(null);
        } else {
            assignments.forEach(replicas -> topic.assignments().add(new CreatePartitionsAssignment().setBrokerIds(replicas)));
        }
        return replication.createPartitions(anonymousContextFor(ApiKeys.CREATE_PARTITIONS), List.of(topic));
    }

    /**
     * Grow the topic to the given active count without naming replicas, which reopens draining partitions and
     * creates the rest, and apply the records.
     */
    List<String> createPartitions(String name, int count) {
        return createPartitions(name, count, null);
    }

    List<String> createPartitions(String name, int count, List<List<Integer>> assignments) {
        var result = createPartitionsResult(name, count, assignments);
        assertEquals(Errors.NONE, Errors.forCode(result.response().get(0).errorCode()), result.response().get(0).errorMessage());
        replay(result.records());
        return describe(result.records());
    }

    /**
     * A request with an empty assignment list, which can only reopen.
     */
    List<String> reopen(String name, int count) {
        return createPartitions(name, count, List.of());
    }

    Errors createPartitionsError(String name, int count, List<List<Integer>> assignments) {
        var result = createPartitionsResult(name, count, assignments);
        Errors error = Errors.forCode(result.response().get(0).errorCode());
        assertNotEquals(Errors.NONE, error);
        assertTrue(result.records().isEmpty(), "A rejected expansion must not write records");
        return error;
    }

    // ---- the periodic check

    /**
     * Run the periodic check of the draining partitions once and apply what it wrote.
     *
     * @return a description of each record, see {@link #describe(ApiMessageAndVersion)}.
     */
    List<String> advance() {
        var result = replication.maybeAdvancePartitionDrains();
        replay(result.records());
        return describe(result.records());
    }

    /**
     * Move the clock to the given time and run the periodic check.
     */
    List<String> advanceAt(long timeMs) {
        sleepUntil(timeMs);
        return advance();
    }

    // ---- ConfirmPartitionDrain

    /**
     * What the current leader would send for the partition as it is now, having applied every record.
     */
    PartitionData report(Uuid topicId, int partitionId) {
        PartitionRegistration partition = partition(topicId, partitionId);
        return new PartitionData()
            .setPartitionIndex(partitionId)
            .setLeaderEpoch(partition.leaderEpoch)
            .setPartitionEpoch(partition.partitionEpoch)
            .setMetadataOffset(ctx.lastReplayedOffset());
    }

    ConfirmPartitionDrainRequestData request(int brokerId, Map<Uuid, List<PartitionData>> partitions) {
        ConfirmPartitionDrainRequestData request = new ConfirmPartitionDrainRequestData()
            .setBrokerId(brokerId)
            .setBrokerEpoch(ctx.currentBrokerEpoch(brokerId));
        partitions.forEach((topicId, topicPartitions) -> request.topics().add(
            new ConfirmPartitionDrainRequestData.TopicData().setTopicId(topicId).setPartitions(topicPartitions)));
        return request;
    }

    ControllerResult<ConfirmPartitionDrainResponseData> send(int brokerId, Map<Uuid, List<PartitionData>> partitions) {
        var result = replication.confirmPartitionDrain(request(brokerId, partitions));
        replay(result.records());
        return result;
    }

    /**
     * Send one partition from the given broker, apply the records, and return the partition's error.
     */
    Errors sendAs(int brokerId, Uuid topicId, PartitionData partition) {
        var result = send(brokerId, Map.of(topicId, List.of(partition)));
        assertEquals(Errors.NONE.code(), result.response().errorCode());
        assertEquals(topicId, result.response().topics().get(0).topicId());
        assertEquals(partition.partitionIndex(), result.response().topics().get(0).partitions().get(0).partitionIndex());
        return Errors.forCode(result.response().topics().get(0).partitions().get(0).errorCode());
    }

    /**
     * Confirm, as the current leader at its current epochs, that the partition is safe to remove.
     */
    Errors confirm(Uuid topicId, int partitionId) {
        return sendAs(partition(topicId, partitionId).leader, topicId, report(topicId, partitionId));
    }

    /**
     * Report, as the current leader at its current epochs, the final offset of the partition.
     */
    Errors reportFinalOffset(Uuid topicId, int partitionId, long logEndOffset) {
        return sendAs(partition(topicId, partitionId).leader, topicId,
            report(topicId, partitionId).setLogEndOffset(logEndOffset));
    }

    // ---- whole steps

    /**
     * Send a DeletePartitions request for the given count and take every draining partition of the topic to at
     * least the given step. For READY_FOR_REMOVAL the highest ID stays SEALED: a final offset for it would
     * remove the whole tail at once.
     */
    void drainTo(String name, Uuid topicId, int count, PartitionDrain.State target) {
        if (target == PartitionDrain.State.NOT_DRAINING) {
            return;
        }
        deletePartitions(name, count);
        takeTo(topicId, drainingIds(topicId), target);
    }

    void takeTo(Uuid topicId, List<Integer> ids, PartitionDrain.State target) {
        if (target == PartitionDrain.State.WRITE_GRACE) {
            return;
        }
        advanceAt(ids.stream().mapToLong(id -> drain(topicId, id).writeFenceMs()).max().orElseThrow());
        ids.forEach(id -> assertTrue(drain(topicId, id).writesFenced(), "Partition " + id + " was not fenced"));
        if (target == PartitionDrain.State.WRITES_FENCED) {
            return;
        }
        ids.forEach(id -> assertEquals(Errors.NONE, confirm(topicId, id)));
        if (target == PartitionDrain.State.CONFIRMED) {
            return;
        }
        advanceAt(ids.stream().mapToLong(id -> drain(topicId, id).deadlineMs()).max().orElseThrow());
        ids.forEach(id -> assertTrue(drain(topicId, id).sealed(), "Partition " + id + " was not sealed"));
        if (target == PartitionDrain.State.SEALED) {
            return;
        }
        int highest = ids.stream().mapToInt(Integer::intValue).max().orElseThrow();
        for (int id : ids) {
            if (id != highest) {
                assertEquals(Errors.NONE, reportFinalOffset(topicId, id, finalOffsetOf(id)));
            }
        }
    }

    /**
     * Send a DeletePartitions request for the given count, take the whole draining tail of the topic through
     * every step and remove it. Each partition ends at {@link #finalOffsetOf(int)}.
     *
     * @return the removed partition IDs in the order of their removal.
     */
    List<Integer> removeTail(String name, Uuid topicId, int count) {
        deletePartitions(name, count);
        return removeDrainingTail(topicId);
    }

    /**
     * Take the draining tail of the topic through the steps that it has not reached yet and remove it.
     *
     * @return the removed partition IDs in the order of their removal.
     */
    List<Integer> removeDrainingTail(Uuid topicId) {
        takeTo(topicId, drainingIds(topicId), PartitionDrain.State.SEALED);
        List<Integer> removedIds = new ArrayList<>();
        List<Integer> ids = drainingIds(topicId);
        for (int i = ids.size() - 1; i >= 0; i--) {
            if (partition(topicId, ids.get(i)) == null) {
                // Its final offset was recorded earlier, so the report of a higher ID removed it as well.
                continue;
            }
            assertEquals(Errors.NONE, reportFinalOffset(topicId, ids.get(i), finalOffsetOf(ids.get(i))));
            lastRecords.stream().filter(record -> record.message() instanceof RemovePartitionRecord)
                .forEach(record -> removedIds.add(((RemovePartitionRecord) record.message()).partitionId()));
        }
        return removedIds;
    }

    /**
     * The final offset that the whole-step helpers report for a partition ID.
     */
    static long finalOffsetOf(int partitionId) {
        return 1000L + partitionId;
    }

    // ---- records

    void replay(List<ApiMessageAndVersion> records) {
        lastRecords = List.copyOf(records);
        ctx.replay(records);
    }

    List<ApiMessageAndVersion> lastRecords() {
        return lastRecords;
    }

    List<String> lastRecordsDescribed() {
        return describe(lastRecords);
    }

    static List<String> describe(List<ApiMessageAndVersion> records) {
        return records.stream().map(PartitionDrainTestContext::describe).toList();
    }

    /**
     * A short description of a record of the drain lifecycle: {@code drain 3}, {@code fence 3},
     * {@code confirm 3@7} (at partition epoch 7), {@code seal 3}, {@code final 3@100} (final offset 100),
     * {@code remove 3@100}, {@code cancel 3}, {@code create 3}.
     */
    static String describe(ApiMessageAndVersion record) {
        if (record.message() instanceof PartitionDrainingRecord draining) {
            int id = draining.partitionId();
            if (!PartitionDrain.isDrain(draining)) {
                return "cancel " + id;
            }
            PartitionDrain drain = PartitionDrain.fromRecord(draining);
            if (drain.hasFinalOffset()) {
                return "final " + id + "@" + drain.finalOffset();
            } else if (drain.sealed()) {
                return "seal " + id;
            } else if (drain.confirmedPartitionEpoch() != PartitionDrain.NO_CONFIRMATION) {
                return "confirm " + id + "@" + drain.confirmedPartitionEpoch();
            } else if (drain.writesFenced()) {
                return "fence " + id;
            } else {
                return "drain " + id;
            }
        } else if (record.message() instanceof RemovePartitionRecord removal) {
            return "remove " + removal.partitionId() + "@" + removal.finalOffset();
        } else if (record.message() instanceof PartitionRecord partition) {
            return "create " + partition.partitionId();
        } else {
            return record.message().getClass().getSimpleName();
        }
    }

    // ---- the metadata image

    /**
     * The topics image that results from every record that the controller has replayed.
     */
    TopicsImage image() {
        TopicsDelta delta = new TopicsDelta(TopicsImage.EMPTY);
        RecordTestUtils.replayAll(delta, ctx.replayedRecords());
        return delta.apply();
    }

    /**
     * Check that the image built from the replayed records agrees with the controller about a topic: the same
     * registrations, the same drain state and the same list of removed partitions.
     */
    void assertImageMatchesController(Uuid topicId) {
        TopicImage topicImage = image().getTopic(topicId);
        assertNotNull(topicImage, "The image has no topic " + topicId);
        Map<Integer, PartitionRegistration> partitions = new TreeMap<>();
        Map<Integer, PartitionDrain> drains = new TreeMap<>();
        Map<Integer, RemovedPartition> removed = new TreeMap<>();
        int highestId = Math.max(
            topicImage.partitions().keySet().stream().mapToInt(Integer::intValue).max().orElse(-1),
            topicImage.removedPartitions().keySet().stream().mapToInt(Integer::intValue).max().orElse(-1));
        // Look a little beyond what the image knows, in case the controller has more.
        for (int id = 0; id <= highestId + 2; id++) {
            if (partition(topicId, id) != null) {
                partitions.put(id, partition(topicId, id));
            }
            if (drain(topicId, id) != null) {
                drains.put(id, drain(topicId, id));
            }
            if (removed(topicId, id) != null) {
                removed.put(id, removed(topicId, id));
            }
        }
        assertEquals(partitions, new TreeMap<>(topicImage.partitions()), "partitions");
        assertEquals(drains, new TreeMap<>(topicImage.drains()), "drains");
        assertEquals(removed, new TreeMap<>(topicImage.removedPartitions()), "removed partitions");
        for (int id : partitions.keySet()) {
            assertEquals(state(topicId, id), topicImage.drainState(id), "drain state of partition " + id);
        }
    }
}
