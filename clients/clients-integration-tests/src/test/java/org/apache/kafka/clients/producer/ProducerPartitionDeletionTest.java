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
package org.apache.kafka.clients.producer;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.PartitionsToDelete;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.internals.BuiltInPartitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.PartitionDrainState;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterFeature;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.ClusterTests;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.server.common.Feature;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Producers that are already running when partitions are deleted: every way of choosing a partition, through
 * the write grace period, the write fence, removal, recreation of the removed IDs, and reopening of a drain.
 */
@ClusterTestDefaults(
    types = {Type.KRAFT},
    brokers = 1,
    serverProperties = {
        @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        @ClusterConfigProperty(key = "offsets.topic.replication.factor", value = "1"),
        @ClusterConfigProperty(key = "offsets.topic.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.replication.factor", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.min.isr", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "group.initial.rebalance.delay.ms", value = "0"),
        @ClusterConfigProperty(key = "partition.drain.check.interval.ms", value = "200")
    }
)
public class ProducerPartitionDeletionTest {
    private static final int KEYS = 64;

    /**
     * A partitioner written the way applications usually write one: hash the key over the partition count.
     */
    public static class KeyModuloPartitioner implements Partitioner {
        @Override
        public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
            return Math.abs(key.hashCode()) % cluster.partitionCountForTopic(topic);
        }

        @Override
        public void close() {
        }

        @Override
        public void configure(Map<String, ?> configs) {
        }
    }

    /**
     * A partitioner that always picks the highest partition it is shown, which is the first one to be deleted.
     */
    public static class HighestPartitionPartitioner implements Partitioner {
        @Override
        public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
            return cluster.partitionsForTopic(topic).stream().mapToInt(PartitionInfo::partition).max().orElseThrow();
        }

        @Override
        public void close() {
        }

        @Override
        public void configure(Map<String, ?> configs) {
        }
    }

    /**
     * A partitioner that only considers partitions with a leader.
     */
    public static class AvailablePartitionsPartitioner implements Partitioner {
        private int next = 0;

        @Override
        public synchronized int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes,
                                          Cluster cluster) {
            List<PartitionInfo> available = cluster.availablePartitionsForTopic(topic);
            return available.get(next++ % available.size()).partition();
        }

        @Override
        public void close() {
        }

        @Override
        public void configure(Map<String, ?> configs) {
        }
    }

    /**
     * One producer per way of choosing a partition. All of them refresh metadata often, as an application that
     * wants to follow partition changes quickly would.
     */
    private static Map<String, Producer<String, String>> producers(ClusterInstance cluster) {
        Map<String, Producer<String, String>> producers = new LinkedHashMap<>();
        producers.put("keyed", stringProducer(cluster, Map.of()));
        producers.put("unkeyed", stringProducer(cluster, Map.of()));
        producers.put("unkeyed-uniform", stringProducer(cluster, Map.of(
            ProducerConfig.PARTITIONER_ADAPTIVE_PARTITIONING_ENABLE_CONFIG, false)));
        producers.put("ignore-keys", stringProducer(cluster, Map.of(ProducerConfig.PARTITIONER_IGNORE_KEYS_CONFIG, true)));
        producers.put("non-idempotent", stringProducer(cluster, Map.of(
            ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false, ProducerConfig.ACKS_CONFIG, "1")));
        producers.put("round-robin", stringProducer(cluster, Map.of(
            ProducerConfig.PARTITIONER_CLASS_CONFIG, RoundRobinPartitioner.class.getName())));
        producers.put("custom-key-modulo", stringProducer(cluster, Map.of(
            ProducerConfig.PARTITIONER_CLASS_CONFIG, KeyModuloPartitioner.class.getName())));
        producers.put("custom-highest", stringProducer(cluster, Map.of(
            ProducerConfig.PARTITIONER_CLASS_CONFIG, HighestPartitionPartitioner.class.getName())));
        producers.put("custom-available", stringProducer(cluster, Map.of(
            ProducerConfig.PARTITIONER_CLASS_CONFIG, AvailablePartitionsPartitioner.class.getName())));
        return producers;
    }

    private static boolean sendsKeys(String name) {
        return !name.startsWith("unkeyed");
    }

    /**
     * Send one record per key (or the same number of records without keys) and return the partition each went to.
     */
    private static Map<String, Integer> send(String name, Producer<String, String> producer, String topic, String phase)
        throws Exception {
        Map<String, Integer> partitions = new LinkedHashMap<>();
        for (int i = 0; i < KEYS; i++) {
            String key = "key-" + i;
            ProducerRecord<String, String> record = sendsKeys(name) ?
                new ProducerRecord<>(topic, key, name + "-" + phase + "-" + i) :
                new ProducerRecord<>(topic, name + "-" + phase + "-" + i);
            try {
                partitions.put(key, producer.send(record).get(30, TimeUnit.SECONDS).partition());
            } catch (ExecutionException e) {
                throw new AssertionError("Producer '" + name + "' failed to send record " + i + " while " + phase, e.getCause());
            }
        }
        return partitions;
    }

    /**
     * Check that the producer used exactly the expected partitions, and that each kind of partitioner placed its
     * records where its own rule says, given the number of partitions that it should currently see.
     */
    private static void verifyRouting(String name, Map<String, Integer> partitions, int activeCount, String phase) {
        Set<Integer> used = new HashSet<>(partitions.values());
        Set<Integer> active = new HashSet<>();
        for (int partition = 0; partition < activeCount; partition++) {
            active.add(partition);
        }
        assertTrue(active.containsAll(used),
            "Producer '" + name + "' wrote to " + used + " while " + phase + " with active partitions " + active);
        switch (name) {
            case "keyed", "non-idempotent" -> partitions.forEach((key, partition) ->
                assertEquals(BuiltInPartitioner.partitionForKey(key.getBytes(StandardCharsets.UTF_8), activeCount), partition,
                    "Producer '" + name + "' placed " + key + " while " + phase));
            case "custom-key-modulo" -> partitions.forEach((key, partition) ->
                assertEquals(Math.abs(key.hashCode()) % activeCount, partition,
                    "Producer '" + name + "' placed " + key + " while " + phase));
            case "custom-highest" -> assertEquals(Set.of(activeCount - 1), used,
                "Producer '" + name + "' must see partition " + (activeCount - 1) + " as the highest while " + phase);
            case "round-robin", "custom-available" -> assertEquals(active, used,
                "Producer '" + name + "' must rotate over every active partition while " + phase);
            default -> { }
        }
    }

    private static void sendAndVerify(Map<String, Producer<String, String>> producers, String topic, int activeCount,
                                      String phase) throws Exception {
        for (Map.Entry<String, Producer<String, String>> entry : producers.entrySet()) {
            TestUtils.waitForCondition(() -> entry.getValue().partitionsFor(topic).size() == activeCount, 30000,
                () -> "Producer '" + entry.getKey() + "' sees " + entry.getValue().partitionsFor(topic).size() +
                    " partitions while " + phase + ", expected " + activeCount);
            verifyRouting(entry.getKey(), send(entry.getKey(), entry.getValue(), topic, phase), activeCount, phase);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(420)
    public void everyPartitionerFollowsDrainRemovalAndRecreation(ClusterInstance cluster) throws Exception {
        String topic = "producer-lifecycle";
        Map<String, Producer<String, String>> producers = producers(cluster);
        try (Admin admin = cluster.admin();
             Producer<String, String> blocker = stringProducer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "producer-lifecycle-blocker"));
             Producer<String, String> explicit = stringProducer(cluster, Map.of(ProducerConfig.MAX_BLOCK_MS_CONFIG, 3000))) {
            createTopic(admin, topic, 4, 0);
            sendAndVerify(producers, topic, 4, "active");
            long tailEndOffset = endOffset(admin, topic, 3);

            // An unresolved transaction in the tail keeps both deleted partitions draining while they are examined.
            // The topic has no write grace period, so the request fences their writes.
            blocker.initTransactions();
            blocker.beginTransaction();
            blocker.send(new ProducerRecord<>(topic, 3, "key", "unresolved")).get(20, TimeUnit.SECONDS);
            explicit.send(new ProducerRecord<>(topic, 3, "key", "explicit-active")).get(20, TimeUnit.SECONDS);
            admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, topic, 3);

            sendAndVerify(producers, topic, 2, "draining");
            // A record that names a draining partition is not moved elsewhere: it fails.
            ExecutionException rejected = assertThrows(ExecutionException.class,
                () -> explicit.send(new ProducerRecord<>(topic, 3, "key", "explicit-draining")).get(30, TimeUnit.SECONDS));
            assertTrue(rejected.getCause() instanceof TimeoutException || rejected.getCause() instanceof NotLeaderOrFollowerException,
                "Unexpected failure for a draining partition: " + rejected.getCause());
            assertEquals(tailEndOffset + 2, endOffset(admin, topic, 3),
                "Nothing but the two records sent before the deletion may reach the draining partition");
            assertEquals(4, describe(admin, topic).partitions().size());

            blocker.abortTransaction();
            waitForCount(admin, topic, 2);
            sendAndVerify(producers, topic, 2, "removed");
            rejected = assertThrows(ExecutionException.class,
                () -> explicit.send(new ProducerRecord<>(topic, 3, "key", "explicit-removed")).get(30, TimeUnit.SECONDS));
            assertTrue(rejected.getCause() instanceof TimeoutException, "Unexpected failure for a removed partition: " +
                rejected.getCause());

            // The removed IDs come back, empty, and every producer starts using them again. Partition 3 goes on
            // after the two records, and the marker of the aborted transaction, with which it ended.
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(4))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, topic, 4);
            assertEquals(tailEndOffset + 3, explicit.send(new ProducerRecord<>(topic, 3, "key", "explicit-recreated"))
                .get(20, TimeUnit.SECONDS).offset());
            sendAndVerify(producers, topic, 4, "recreated");
        } finally {
            producers.values().forEach(Producer::close);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void everyPartitionerReturnsToReopenedPartitions(ClusterInstance cluster) throws Exception {
        String topic = "producer-reopen";
        Map<String, Producer<String, String>> producers = producers(cluster);
        try (Admin admin = cluster.admin(); Producer<String, String> explicit = stringProducer(cluster, Map.of())) {
            createTopic(admin, topic, 4, 600000);
            sendAndVerify(producers, topic, 4, "active");
            long tailEndOffset = endOffset(admin, topic, 3);

            admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, topic, 3);
            sendAndVerify(producers, topic, 2, "draining");

            // Reopening only partition 2 leaves partition 3 draining.
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(3))).all().get(20, TimeUnit.SECONDS);
            sendAndVerify(producers, topic, 3, "partly reopened");
            assertEquals(tailEndOffset, endOffset(admin, topic, 3));

            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(4))).all().get(20, TimeUnit.SECONDS);
            sendAndVerify(producers, topic, 4, "reopened");
            // The reopened partition is the one that was draining, with its records still in place.
            assertEquals(endOffset(admin, topic, 3), explicit.send(new ProducerRecord<>(topic, 3, "key", "explicit-reopened"))
                .get(20, TimeUnit.SECONDS).offset());
            assertTrue(endOffset(admin, topic, 3) > tailEndOffset);
        } finally {
            producers.values().forEach(Producer::close);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void producerWithStaleMetadataConvergesOnTheActivePartitions(ClusterInstance cluster) throws Exception {
        String topic = "producer-stale-metadata";
        // This producer never refreshes metadata on its own: only a rejected write tells it that anything changed.
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = stringProducer(cluster, Map.of(
                 ProducerConfig.METADATA_MAX_AGE_CONFIG, 600000,
                 ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 6000,
                 ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000))) {
            createTopic(admin, topic, 4, 600000);
            Set<Integer> usedBefore = new HashSet<>();
            for (int i = 0; i < KEYS; i++) {
                usedBefore.add(producer.send(new ProducerRecord<>(topic, "key-" + i, "before-" + i))
                    .get(20, TimeUnit.SECONDS).partition());
            }
            assertEquals(Set.of(0, 1, 2, 3), usedBefore);
            admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, topic, 3);

            // Records already routed to a draining partition may fail. The producer must then learn the new
            // partition set and deliver everything that follows.
            int failures = 0;
            int consecutiveSuccesses = 0;
            long deadline = System.currentTimeMillis() + 120000;
            for (int i = 0; consecutiveSuccesses < 2 * KEYS; i++) {
                assertTrue(System.currentTimeMillis() < deadline,
                    "The producer did not converge on the active partitions after " + failures + " failed sends");
                try {
                    int partition = producer.send(new ProducerRecord<>(topic, "key-" + (i % KEYS), "after-" + i))
                        .get(30, TimeUnit.SECONDS).partition();
                    assertTrue(partition < 2, "A record was written to draining partition " + partition);
                    consecutiveSuccesses++;
                } catch (ExecutionException e) {
                    assertTrue(e.getCause() instanceof TimeoutException || e.getCause() instanceof NotLeaderOrFollowerException,
                        "Unexpected failure while the producer converges: " + e.getCause());
                    failures++;
                    consecutiveSuccesses = 0;
                }
            }
            assertEquals(2, producer.partitionsFor(topic).size());
            assertTrue(failures <= 2 * KEYS, "Too many failed sends before convergence: " + failures);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(420)
    public void transactionalProducerAcrossDrainRemovalAndRecreation(ClusterInstance cluster) throws Exception {
        String topic = "producer-transactional";
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = stringProducer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "producer-transactional-id",
                 ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 6000,
                 ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000,
                 ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000))) {
            createTopic(admin, topic, 3, 0);
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(topic, 0, "key", "committed-0")).get(20, TimeUnit.SECONDS);
            producer.send(new ProducerRecord<>(topic, 2, "key", "committed-2")).get(20, TimeUnit.SECONDS);
            producer.commitTransaction();

            // The partition is deleted in the middle of a transaction that has already written to it.
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(topic, 2, "key", "open-2")).get(20, TimeUnit.SECONDS);
            admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, topic, 2);
            TestUtils.waitForCondition(() -> producer.partitionsFor(topic).size() == 2, 30000,
                "The transactional producer must stop seeing the draining partition");
            for (int i = 0; i < KEYS; i++) {
                assertTrue(producer.send(new ProducerRecord<>(topic, "key-" + i, "open-" + i))
                    .get(20, TimeUnit.SECONDS).partition() < 2);
            }
            // Another write addressed to it is refused, and the application gives up on the transaction.
            ExecutionException rejected = assertThrows(ExecutionException.class,
                () -> producer.send(new ProducerRecord<>(topic, 2, "key", "refused-2")).get(30, TimeUnit.SECONDS));
            assertTrue(rejected.getCause() instanceof TimeoutException || rejected.getCause() instanceof NotLeaderOrFollowerException,
                "Unexpected failure for a draining partition: " + rejected.getCause());
            producer.abortTransaction();

            // The abort marker was the last thing the partition was waiting for.
            waitForCount(admin, topic, 2);
            producer.beginTransaction();
            for (int i = 0; i < KEYS; i++) {
                assertTrue(producer.send(new ProducerRecord<>(topic, "key-" + i, "after-removal-" + i))
                    .get(20, TimeUnit.SECONDS).partition() < 2);
            }
            producer.commitTransaction();

            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(3))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, topic, 3);
            TestUtils.waitForCondition(() -> producer.partitionsFor(topic).size() == 3, 30000,
                "The transactional producer must see the recreated partition");
            // The removed partition ended after two records and the markers of their two transactions.
            producer.beginTransaction();
            assertEquals(4L, producer.send(new ProducerRecord<>(topic, 2, "key", "recreated-aborted"))
                .get(20, TimeUnit.SECONDS).offset());
            producer.abortTransaction();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(topic, 2, "key", "recreated-committed")).get(20, TimeUnit.SECONDS);
            producer.commitTransaction();

            // A reader of committed data sees one record in the recreated partition and none of the removed ones.
            assertEquals(List.of("recreated-committed"), consumeCommitted(cluster, topic, 2, 1));
            List<String> retained = consumeCommitted(cluster, topic, 0, 1);
            assertEquals("committed-0", retained.get(0));
            assertTrue(retained.stream().noneMatch(value -> value.startsWith("open-")),
                "Records of the aborted transaction must stay invisible: " + retained);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void consumeTransformProduceReadsADrainingPartitionToItsEnd(ClusterInstance cluster) throws Exception {
        String source = "producer-eos-source";
        String sink = "producer-eos-sink";
        TopicPartition tail = new TopicPartition(source, 1);
        try (Admin admin = cluster.admin(); Producer<String, String> loader = stringProducer(cluster, Map.of())) {
            createTopic(admin, source, 2, 600000);
            createTopic(admin, sink, 1, 600000);
            for (int i = 0; i < 5; i++) {
                loader.send(new ProducerRecord<>(source, 1, "key", "input-" + i)).get(20, TimeUnit.SECONDS);
            }
            admin.deletePartitions(Map.of(source, PartitionsToDelete.decreaseTo(1))).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, source, 1);

            for (String protocol : List.of("classic", "consumer")) {
                String groupId = "producer-eos-group-" + protocol;
                try (Consumer<String, String> consumer = stringConsumer(cluster, Map.of(
                         ConsumerConfig.GROUP_ID_CONFIG, groupId, ConsumerConfig.GROUP_PROTOCOL_CONFIG, protocol));
                     Producer<String, String> producer = stringProducer(cluster, Map.of(
                         ProducerConfig.TRANSACTIONAL_ID_CONFIG, "producer-eos-" + protocol))) {
                    producer.initTransactions();
                    consumer.subscribe(List.of(source));
                    int processed = 0;
                    long deadline = System.currentTimeMillis() + 60000;
                    while (processed < 5) {
                        assertTrue(System.currentTimeMillis() < deadline, "Processed only " + processed + " records with " + protocol);
                        var records = consumer.poll(Duration.ofMillis(200));
                        if (records.isEmpty()) {
                            continue;
                        }
                        // Each batch is transformed and its input offsets are committed in one transaction, with
                        // the input offsets belonging to a partition that is draining.
                        producer.beginTransaction();
                        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
                        for (var record : records) {
                            producer.send(new ProducerRecord<>(sink, record.key(), protocol + "-" + record.value()));
                            offsets.put(new TopicPartition(record.topic(), record.partition()),
                                new OffsetAndMetadata(record.offset() + 1));
                            processed++;
                        }
                        producer.sendOffsetsToTransaction(offsets, consumer.groupMetadata());
                        producer.commitTransaction();
                    }
                    // The offsets become the position of the group when the marker of the transaction is written.
                    TestUtils.waitForCondition(() -> Long.valueOf(5L).equals(committedOffset(admin, groupId, tail)), 30000,
                        "Transactional offset of " + protocol);
                }
            }
            List<String> outputs = consumeCommitted(cluster, sink, 0, 10);
            for (String protocol : List.of("classic", "consumer")) {
                for (int i = 0; i < 5; i++) {
                    assertTrue(outputs.contains(protocol + "-input-" + i), "Missing output for " + protocol + ": " + outputs);
                }
            }
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(420)
    public void producersThatWereIdleThroughTheRemovalConvergeAfterwards(ClusterInstance cluster) throws Exception {
        String topic = "producer-idle";
        // Neither producer refreshes metadata on its own, and neither sends anything while the partitions are
        // draining and being removed. The first they hear of it is a failed write to a partition that is gone.
        Map<String, Object> idle = Map.of(
            ProducerConfig.METADATA_MAX_AGE_CONFIG, 600000,
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 6000,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000,
            ProducerConfig.MAX_BLOCK_MS_CONFIG, 10000);
        Map<String, Object> idleTransactional = new HashMap<>(idle);
        idleTransactional.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "producer-idle-id");
        try (Admin admin = cluster.admin();
             Producer<String, String> plain = stringProducer(cluster, idle);
             Producer<String, String> transactional = stringProducer(cluster, idleTransactional)) {
            createTopic(admin, topic, 4, 0);
            transactional.initTransactions();
            transactional.beginTransaction();
            for (int i = 0; i < KEYS; i++) {
                plain.send(new ProducerRecord<>(topic, "key-" + i, "before-" + i)).get(20, TimeUnit.SECONDS);
                transactional.send(new ProducerRecord<>(topic, "key-" + i, "before-" + i)).get(20, TimeUnit.SECONDS);
            }
            transactional.commitTransaction();
            admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, topic, 2);

            int plainFailures = sendUntilConverged("the idle producer", (key, value) ->
                plain.send(new ProducerRecord<>(topic, key, value)).get(30, TimeUnit.SECONDS).partition());
            // Each record of the transactional producer is its own transaction, aborted when its write fails.
            int transactionalFailures = sendUntilConverged("the idle transactional producer", (key, value) -> {
                transactional.beginTransaction();
                try {
                    int partition = transactional.send(new ProducerRecord<>(topic, key, value)).get(30, TimeUnit.SECONDS).partition();
                    transactional.commitTransaction();
                    return partition;
                } catch (ExecutionException e) {
                    transactional.abortTransaction();
                    throw e;
                }
            });
            assertEquals(2, plain.partitionsFor(topic).size());
            assertEquals(2, transactional.partitionsFor(topic).size());
            assertTrue(plainFailures <= KEYS && transactionalFailures <= KEYS,
                "Too many failed sends before convergence: " + plainFailures + " and " + transactionalFailures);
        }
    }

    private interface Send {
        int partition(String key, String value) throws Exception;
    }

    /**
     * Keep sending keyed records until a long run of them succeeds on the two partitions that are left. A record
     * that was routed to a partition that has gone may fail; the producer must then learn the new partition set.
     * Returns the number of sends that failed on the way.
     */
    private static int sendUntilConverged(String who, Send send) throws Exception {
        int failures = 0;
        int consecutiveSuccesses = 0;
        long deadline = System.currentTimeMillis() + 150000;
        for (int i = 0; consecutiveSuccesses < 2 * KEYS; i++) {
            assertTrue(System.currentTimeMillis() < deadline,
                who + " did not converge on the remaining partitions after " + failures + " failed sends");
            try {
                int partition = send.partition("key-" + (i % KEYS), "after-" + i);
                assertTrue(partition < 2, who + " wrote to removed partition " + partition);
                consecutiveSuccesses++;
            } catch (ExecutionException e) {
                assertTrue(e.getCause() instanceof TimeoutException || e.getCause() instanceof NotLeaderOrFollowerException ||
                    e.getCause() instanceof UnknownTopicOrPartitionException, "Unexpected failure for " + who + ": " + e.getCause());
                failures++;
                consecutiveSuccesses = 0;
            }
        }
        return failures;
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void transactionOfACrashedProducerTimesOutAndReleasesTheDrain(ClusterInstance cluster) throws Exception {
        String topic = "producer-crashed";
        try (Admin admin = cluster.admin()) {
            createTopic(admin, topic, 2, 0);
            // The producer writes to the tail inside a transaction and then disappears without finishing it.
            Producer<String, String> crashed = stringProducer(cluster, Map.of(
                ProducerConfig.TRANSACTIONAL_ID_CONFIG, "producer-crashed-id",
                ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 10000));
            crashed.initTransactions();
            crashed.beginTransaction();
            crashed.send(new ProducerRecord<>(topic, 1, "key", "abandoned")).get(20, TimeUnit.SECONDS);
            crashed.close(Duration.ZERO);
            admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(1))).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, topic, 1);

            // Nobody intervenes: the coordinator aborts the transaction when it times out, and its abort marker
            // is accepted by the draining partition.
            waitForCount(admin, topic, 1);
            try (Producer<String, String> restarted = stringProducer(cluster, Map.of(
                ProducerConfig.TRANSACTIONAL_ID_CONFIG, "producer-crashed-id"))) {
                restarted.initTransactions();
                restarted.beginTransaction();
                restarted.send(new ProducerRecord<>(topic, 0, "key", "after-restart")).get(20, TimeUnit.SECONDS);
                restarted.commitTransaction();
            }
            assertEquals(List.of("after-restart"), consumeCommitted(cluster, topic, 0, 1));
        }
    }

    private static Long committedOffset(Admin admin, String groupId, TopicPartition partition) throws Exception {
        OffsetAndMetadata committed = admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata()
            .get(20, TimeUnit.SECONDS).get(partition);
        return committed == null ? null : committed.offset();
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, serverProperties = {
        @ClusterConfigProperty(key = "offsets.retention.check.interval.ms", value = "1000")
    })
    @Timeout(300)
    public void transactionWithInputOffsetsOfARemovedPartitionCanBeCommittedAndAborted(ClusterInstance cluster) throws Exception {
        String source = "producer-late-offsets-source";
        String sink = "producer-late-offsets-sink";
        String groupId = "producer-late-offsets-group";
        TopicPartition tail = new TopicPartition(source, 1);
        Producer<String, String> producer = stringProducer(cluster, Map.of(
            ProducerConfig.TRANSACTIONAL_ID_CONFIG, "producer-late-offsets-id",
            ProducerConfig.MAX_BLOCK_MS_CONFIG, 15000));
        try (Admin admin = cluster.admin();
             Producer<String, String> loader = stringProducer(cluster, Map.of());
             Consumer<String, String> consumer = stringConsumer(cluster, Map.of(ConsumerConfig.GROUP_ID_CONFIG, groupId))) {
            createTopic(admin, source, 2, 0);
            createTopic(admin, sink, 1, 600000);
            for (int i = 0; i < 3; i++) {
                loader.send(new ProducerRecord<>(source, 1, "key", "input-" + i)).get(20, TimeUnit.SECONDS);
            }
            // The application reads the last records of the tail, and is still working on them when the
            // partition, which holds nothing that anyone is waiting to write, is removed.
            consumer.assign(List.of(tail));
            consumer.seekToBeginning(List.of(tail));
            List<String> inputs = new ArrayList<>();
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100)).forEach(record -> inputs.add(record.value()));
                return inputs.size() == 3;
            }, 30000, "The application must read the tail");
            admin.deletePartitions(Map.of(source, PartitionsToDelete.decreaseTo(1))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, source, 1);

            // It then writes its results and its input position in one transaction. The position is the offset
            // at which the removed partition ended: the transaction commits, and the offset is kept.
            producer.initTransactions();
            long start = System.currentTimeMillis();
            producer.beginTransaction();
            for (String input : inputs) {
                producer.send(new ProducerRecord<>(sink, "key", "output-of-" + input));
            }
            producer.sendOffsetsToTransaction(Map.of(tail, new OffsetAndMetadata(3L)), consumer.groupMetadata());
            producer.commitTransaction();
            assertTrue(System.currentTimeMillis() - start < 15000, "The transaction was held up by the removed input partition");
            TestUtils.waitForCondition(() -> Long.valueOf(3L).equals(committedOffset(admin, groupId, tail)), 30000,
                "The final offset of the removed partition was not committed with the transaction");

            // A transaction that names the removed partition can be aborted as well. Its offset is not applied.
            start = System.currentTimeMillis();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(sink, "key", "aborted-output"));
            producer.sendOffsetsToTransaction(Map.of(tail, new OffsetAndMetadata(2L)), consumer.groupMetadata());
            producer.abortTransaction();
            assertTrue(System.currentTimeMillis() - start < 15000, "The abort was held up by the removed input partition");

            // The offset survives the cleanup of the coordinator, which runs every second in this cluster.
            assertEquals(List.of("output-of-input-0", "output-of-input-1", "output-of-input-2"), consumeCommitted(cluster, sink, 0, 3));
            assertEquals(3L, committedOffset(admin, groupId, tail));

            // A position inside the removed data is accepted too, so that the results of the transaction are not
            // lost. The offset itself refers to data that is gone, and the cleanup deletes it.
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(sink, "key", "output-of-a-late-transaction"));
            producer.sendOffsetsToTransaction(Map.of(tail, new OffsetAndMetadata(1L)), consumer.groupMetadata());
            producer.commitTransaction();
            assertEquals(List.of("output-of-input-0", "output-of-input-1", "output-of-input-2", "output-of-a-late-transaction"),
                consumeCommitted(cluster, sink, 0, 4));
            TestUtils.waitForCondition(() -> committedOffset(admin, groupId, tail) == null, 60000,
                "The offset inside the removed data was not cleaned up");
        } finally {
            // A producer whose transaction cannot finish would otherwise wait for it without limit.
            producer.close(Duration.ofSeconds(5));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void transactionalOffsetAboveTheFinalOffsetIsRefusedUntilThePartitionIdExistsAgain(ClusterInstance cluster) throws Exception {
        String source = "producer-recreated-offsets-source";
        String sink = "producer-recreated-offsets-sink";
        String groupId = "producer-recreated-offsets-group";
        TopicPartition tail = new TopicPartition(source, 1);
        Producer<String, String> producer = stringProducer(cluster, Map.of(
            ProducerConfig.TRANSACTIONAL_ID_CONFIG, "producer-recreated-offsets-id",
            ProducerConfig.MAX_BLOCK_MS_CONFIG, 6000));
        try (Admin admin = cluster.admin();
             Producer<String, String> loader = stringProducer(cluster, Map.of());
             Consumer<String, String> consumer = stringConsumer(cluster, Map.of(ConsumerConfig.GROUP_ID_CONFIG, groupId))) {
            createTopic(admin, source, 2, 0);
            createTopic(admin, sink, 1, 600000);
            for (int i = 0; i < 3; i++) {
                loader.send(new ProducerRecord<>(source, 1, "key", "input-" + i)).get(20, TimeUnit.SECONDS);
            }
            admin.deletePartitions(Map.of(source, PartitionsToDelete.decreaseTo(1))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, source, 1);

            // The removed partition ended at offset 3. An offset above that can only belong to a partition that
            // was created again with this ID, which the coordinator does not see: it refuses the offset, and the
            // producer keeps trying until it gives up.
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(sink, "key", "output"));
            assertThrows(TimeoutException.class, () -> producer.sendOffsetsToTransaction(
                Map.of(tail, new OffsetAndMetadata(4L)), consumer.groupMetadata()));
            assertNull(committedOffset(admin, groupId, tail));

            // The ID is created again and written to. The offset that the producer is still trying to add is now
            // accepted, and the transaction commits.
            admin.createPartitions(Map.of(source, NewPartitions.increaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, source, 2);
            assertEquals(3L, loader.send(new ProducerRecord<>(source, 1, "key", "new-input-0")).get(20, TimeUnit.SECONDS).offset());
            assertEquals(4L, loader.send(new ProducerRecord<>(source, 1, "key", "new-input-1")).get(20, TimeUnit.SECONDS).offset());
            TestUtils.waitForCondition(() -> {
                try {
                    producer.commitTransaction();
                    return true;
                } catch (TimeoutException e) {
                    return false;
                }
            }, 90000, "The transaction did not commit after the partition was created again");
            TestUtils.waitForCondition(() -> Long.valueOf(4L).equals(committedOffset(admin, groupId, tail)), 30000,
                "The offset of the recreated partition was not committed with the transaction");
            assertEquals(List.of("output"), consumeCommitted(cluster, sink, 0, 1));

            // The group resumes at its committed position in the recreated partition.
            consumer.assign(List.of(tail));
            List<String> read = new ArrayList<>();
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100)).forEach(record -> read.add(record.value()));
                return !read.isEmpty();
            }, 30000, "The group must resume at its committed position");
            assertEquals(List.of("new-input-1"), read);
        } finally {
            // A producer whose transaction cannot finish would otherwise wait for it without limit.
            producer.close(Duration.ofSeconds(5));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void producersThatRefreshWithinTheGracePeriodSeeNoFailedSend(ClusterInstance cluster) throws Exception {
        String topic = "producer-grace";
        TopicPartition tail = new TopicPartition(topic, 3);
        try (Admin admin = cluster.admin();
             Producer<String, String> keyed = stringProducer(cluster, Map.of());
             Producer<String, String> unkeyed = stringProducer(cluster, Map.of());
             Producer<String, String> transactional = stringProducer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "producer-grace-id"));
             Producer<String, String> lingering = stringProducer(cluster, Map.of(ProducerConfig.LINGER_MS_CONFIG, 4000))) {
            admin.createTopics(List.of(new NewTopic(topic, 4, (short) 1).configs(Map.of(
                TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "20000",
                TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "0")))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, topic, 4);
            Set<Integer> usedBefore = new HashSet<>();
            for (int i = 0; i < KEYS; i++) {
                usedBefore.add(keyed.send(new ProducerRecord<>(topic, "key-" + i, "before-" + i)).get(20, TimeUnit.SECONDS).partition());
                unkeyed.send(new ProducerRecord<String, String>(topic, "before-" + i)).get(20, TimeUnit.SECONDS);
            }
            assertEquals(Set.of(0, 1, 2, 3), usedBefore);
            lingering.send(new ProducerRecord<>(topic, 0, "key", "warm-up"));
            lingering.flush();
            // A transaction that has written to the tail is open when the drain starts.
            transactional.initTransactions();
            transactional.beginTransaction();
            transactional.send(new ProducerRecord<>(topic, 3, "key", "open-in-tail")).get(20, TimeUnit.SECONDS);
            long endOffsetBefore = endOffset(admin, topic, 3);

            // Records are waiting in a producer's buffer for the tail when the drain starts.
            List<Future<RecordMetadata>> queued = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                queued.add(lingering.send(new ProducerRecord<>(topic, 3, "key", "queued-" + i)));
            }
            admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, topic, 3);
            long fenceMs = describe(admin, topic).partitions().get(3).drainWriteFenceMs().orElseThrow();

            // Every producer learns of the drain from its periodic metadata refresh, long before the fence.
            for (Producer<String, String> producer : List.of(keyed, unkeyed, transactional, lingering)) {
                TestUtils.waitForCondition(() -> producer.partitionsFor(topic).size() == 2, 30000,
                    "A producer did not refresh its metadata within the grace period");
            }
            assertTrue(System.currentTimeMillis() < fenceMs, "The producers must have refreshed before the write fence");

            // What was queued for the tail is delivered there, and the open transaction commits.
            for (Future<RecordMetadata> send : queued) {
                assertEquals(tail, new TopicPartition(send.get(20, TimeUnit.SECONDS).topic(), send.get().partition()));
            }
            for (int i = 0; i < KEYS; i++) {
                assertTrue(transactional.send(new ProducerRecord<>(topic, "key-" + i, "open-" + i)).get(20, TimeUnit.SECONDS).partition() < 2);
            }
            transactional.commitTransaction();
            assertTrue(System.currentTimeMillis() < fenceMs, "The queued records and the transaction must have completed before the write fence");
            // Five records and the commit marker reached the tail after the drain was accepted.
            TestUtils.waitForCondition(() -> endOffset(admin, topic, 3) == endOffsetBefore + 6, 30000,
                () -> "Expected the queued records and the commit marker in the draining partition");

            // New records go to the active partitions only, through the fence and the removal, and none fails.
            int sent = 0;
            while (describe(admin, topic).partitions().size() > 2 || sent < 2 * KEYS) {
                assertTrue(sent < 100000, "The tail was not removed");
                String key = "key-" + (sent % KEYS);
                assertEquals(BuiltInPartitioner.partitionForKey(key.getBytes(StandardCharsets.UTF_8), 2),
                    keyed.send(new ProducerRecord<>(topic, key, "after-" + sent)).get(20, TimeUnit.SECONDS).partition());
                assertTrue(unkeyed.send(new ProducerRecord<String, String>(topic, "after-" + sent)).get(20, TimeUnit.SECONDS).partition() < 2);
                sent++;
            }
            transactional.beginTransaction();
            assertTrue(transactional.send(new ProducerRecord<>(topic, "key-0", "after-removal")).get(20, TimeUnit.SECONDS).partition() < 2);
            transactional.commitTransaction();
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void recordThatNamesADrainingPartitionIsWrittenInTheGracePeriodAndRejectedOnceWritesAreFenced(
        ClusterInstance cluster
    ) throws Exception {
        String topic = "producer-explicit-grace";
        // If the producer waited for the named partition to appear among the partitions that it routes to, send()
        // would block for max.block.ms, which is longer than every wait of this test.
        try (Admin admin = cluster.admin();
             Producer<String, String> producer = stringProducer(cluster, Map.of(
                 ProducerConfig.MAX_BLOCK_MS_CONFIG, 120000,
                 ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 6000,
                 ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000));
             Producer<String, String> transactional = stringProducer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "producer-explicit-grace-id",
                 ProducerConfig.MAX_BLOCK_MS_CONFIG, 120000))) {
            admin.createTopics(List.of(new NewTopic(topic, 4, (short) 1).configs(Map.of(
                TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "20000",
                TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, "600000")))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, topic, 4);
            transactional.initTransactions();
            assertEquals(0L, producer.send(new ProducerRecord<>(topic, 3, "key", "before")).get(20, TimeUnit.SECONDS).offset());

            admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, topic, 3);
            long fenceMs = describe(admin, topic).partitions().get(3).drainWriteFenceMs().orElseThrow();
            for (Producer<String, String> each : List.of(producer, transactional)) {
                TestUtils.waitForCondition(() -> each.partitionsFor(topic).size() == 2, 30000,
                    "A producer did not learn of the drain within the grace period");
            }

            // Both producers know that partitions 2 and 3 are draining. Records that name them are still sent
            // there, and the leaders accept them.
            RecordMetadata inTail = producer.send(new ProducerRecord<>(topic, 3, "key", "grace-3")).get(20, TimeUnit.SECONDS);
            assertEquals(3, inTail.partition());
            assertEquals(1L, inTail.offset());
            assertEquals(2, producer.send(new ProducerRecord<>(topic, 2, null, "grace-2")).get(20, TimeUnit.SECONDS).partition());
            transactional.beginTransaction();
            assertEquals(3, transactional.send(new ProducerRecord<>(topic, 3, "key", "grace-txn-3")).get(20, TimeUnit.SECONDS).partition());
            transactional.commitTransaction();
            assertTrue(System.currentTimeMillis() < fenceMs, "The records must have been written before the write fence");
            // "before", "grace-3", the transactional record and its commit marker.
            TestUtils.waitForCondition(() -> endOffset(admin, topic, 3) == 4L, 30000,
                () -> "Expected the records that named the draining partition in it");
            assertEquals(1L, endOffset(admin, topic, 2));
            // Records that leave the choice to the producer do not go there.
            for (int i = 0; i < KEYS; i++) {
                assertTrue(producer.send(new ProducerRecord<>(topic, "key-" + i, "routed-" + i)).get(20, TimeUnit.SECONDS).partition() < 2);
            }
            assertEquals(4L, endOffset(admin, topic, 3));

            // Once writes are fenced, the leader rejects such a record, and the producer reports the failure.
            TestUtils.waitForCondition(() -> describe(admin, topic).partitions().get(3).drainState() != PartitionDrainState.WRITE_GRACE,
                60000, "The controller did not fence the writes of the draining partition");
            ExecutionException rejected = assertThrows(ExecutionException.class,
                () -> producer.send(new ProducerRecord<>(topic, 3, "key", "fenced-3")).get(30, TimeUnit.SECONDS));
            assertTrue(rejected.getCause() instanceof TimeoutException || rejected.getCause() instanceof NotLeaderOrFollowerException,
                "Unexpected failure for a fenced partition: " + rejected.getCause());
            assertEquals(4L, endOffset(admin, topic, 3));
            assertEquals(4, describe(admin, topic).partitions().size(), "The partitions are still draining");

            // The producer itself is fine, and it writes to the partition again when the drain is cancelled.
            assertTrue(producer.send(new ProducerRecord<>(topic, "key", "after-fence")).get(20, TimeUnit.SECONDS).partition() < 2);
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(4))).all().get(20, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> !describe(admin, topic).partitions().get(3).isDraining(), 30000,
                "The drain was not cancelled");
            TestUtils.waitForCondition(() -> {
                try {
                    return producer.send(new ProducerRecord<>(topic, 3, "key", "reopened-3")).get(20, TimeUnit.SECONDS).offset() == 4L;
                } catch (ExecutionException e) {
                    // The leader may not have lifted the fence yet.
                    return false;
                }
            }, 60000, "The reopened partition did not accept a record that names it");
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void batchQueuedForAFencedPartitionFailsAndIsNotMovedElsewhere(ClusterInstance cluster) throws Exception {
        String topic = "producer-queued-fenced";
        try (Admin admin = cluster.admin();
             Producer<String, String> lingering = stringProducer(cluster, Map.of(
                 ProducerConfig.LINGER_MS_CONFIG, 8000,
                 ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30000,
                 ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false,
                 ProducerConfig.ACKS_CONFIG, "all",
                 ProducerConfig.RETRIES_CONFIG, 1,
                 ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 100))) {
            createTopic(admin, topic, 3, 600000);
            lingering.send(new ProducerRecord<>(topic, 2, "key", "before"));
            lingering.flush();
            assertEquals(1L, endOffset(admin, topic, 2));

            // The record is queued for the tail when the request fences its writes.
            Future<RecordMetadata> queued = lingering.send(new ProducerRecord<>(topic, 2, "key", "queued"));
            admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForDraining(admin, topic, 2);
            TestUtils.waitForCondition(() -> lingering.partitionsFor(topic).size() == 2, 30000,
                "The producer must learn of the drain");
            lingering.flush();

            // It keeps its partition, so it fails. The producer does not choose another partition for it.
            ExecutionException e = assertThrows(ExecutionException.class, () -> queued.get(40, TimeUnit.SECONDS));
            assertTrue(e.getCause() instanceof NotLeaderOrFollowerException || e.getCause() instanceof TimeoutException,
                "Unexpected failure for a record queued for a fenced partition: " + e.getCause());
            assertEquals(1L, endOffset(admin, topic, 2));
            assertEquals(0L, endOffset(admin, topic, 0));
            assertEquals(0L, endOffset(admin, topic, 1));
            // The producer itself is fine.
            assertTrue(lingering.send(new ProducerRecord<>(topic, "key", "after")).get(40, TimeUnit.SECONDS).partition() < 2);
        }
    }

    @ClusterTests({
        @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, features = {
            @ClusterFeature(feature = Feature.TRANSACTION_VERSION, version = 1)}),
        @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, features = {
            @ClusterFeature(feature = Feature.TRANSACTION_VERSION, version = 2)})
    })
    @Timeout(300)
    public void producersThatWroteBeforeTheRemovalWriteToTheRecreatedPartition(ClusterInstance cluster) throws Exception {
        String topic = "producer-across-recreation";
        try (Admin admin = cluster.admin();
             Producer<String, String> idempotent = stringProducer(cluster, Map.of());
             Producer<String, String> transactional = stringProducer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "producer-across-recreation-id"))) {
            createTopic(admin, topic, 2, 0);
            // Both producers write several batches to the tail, so that their next sequence number is not 0.
            transactional.initTransactions();
            transactional.beginTransaction();
            for (int i = 0; i < 3; i++) {
                idempotent.send(new ProducerRecord<>(topic, 1, "key", "idempotent-before-" + i)).get(20, TimeUnit.SECONDS);
                transactional.send(new ProducerRecord<>(topic, 1, "key", "transactional-before-" + i)).get(20, TimeUnit.SECONDS);
            }
            transactional.commitTransaction();
            // Six records and one commit marker.
            TestUtils.waitForCondition(() -> endOffset(admin, topic, 1) == 7L, 30000, "The commit marker was not written");

            admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(1))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, topic, 1);
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(2))).all().get(20, TimeUnit.SECONDS);
            waitForCount(admin, topic, 2);
            for (Producer<String, String> producer : List.of(idempotent, transactional)) {
                TestUtils.waitForCondition(() -> producer.partitionsFor(topic).size() == 2, 30000,
                    "A producer did not see the recreated partition");
            }

            // The recreated partition has no state for either producer. Both go on without a sequence error.
            assertEquals(7L, idempotent.send(new ProducerRecord<>(topic, 1, "key", "idempotent-after-0")).get(20, TimeUnit.SECONDS).offset());
            assertEquals(8L, idempotent.send(new ProducerRecord<>(topic, 1, "key", "idempotent-after-1")).get(20, TimeUnit.SECONDS).offset());
            transactional.beginTransaction();
            assertEquals(9L, transactional.send(new ProducerRecord<>(topic, 1, "key", "transactional-after-0")).get(20, TimeUnit.SECONDS).offset());
            assertEquals(10L, transactional.send(new ProducerRecord<>(topic, 1, "key", "transactional-after-1")).get(20, TimeUnit.SECONDS).offset());
            transactional.commitTransaction();
            transactional.beginTransaction();
            transactional.send(new ProducerRecord<>(topic, 1, "key", "transactional-aborted")).get(20, TimeUnit.SECONDS);
            transactional.abortTransaction();
            assertEquals(List.of("idempotent-after-0", "idempotent-after-1", "transactional-after-0", "transactional-after-1"),
                consumeCommitted(cluster, topic, 1, 4));
        }
    }

    private static Producer<String, String> stringProducer(ClusterInstance cluster, Map<String, Object> overrides) {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 20000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 15000);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000);
        config.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 120000);
        config.put(ProducerConfig.METADATA_MAX_AGE_CONFIG, 1000);
        config.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        config.putAll(overrides);
        return cluster.producer(config);
    }

    private static Consumer<String, String> stringConsumer(ClusterInstance cluster, Map<String, Object> overrides) {
        Map<String, Object> config = new HashMap<>(overrides);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        return cluster.consumer(config);
    }

    private static List<String> consumeCommitted(ClusterInstance cluster, String topic, int partition, int atLeast)
        throws Exception {
        try (Consumer<String, String> consumer = stringConsumer(cluster, Map.of())) {
            TopicPartition topicPartition = new TopicPartition(topic, partition);
            consumer.assign(List.of(topicPartition));
            consumer.seekToBeginning(List.of(topicPartition));
            List<String> values = new ArrayList<>();
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100)).forEach(record -> values.add(record.value()));
                return values.size() >= atLeast;
            }, 30000, () -> "Expected " + atLeast + " committed records in " + topicPartition + " but read " + values);
            for (int i = 0; i < 5; i++) {
                consumer.poll(Duration.ofMillis(100)).forEach(record -> values.add(record.value()));
            }
            return values;
        }
    }

    private static long endOffset(Admin admin, String topic, int partition) throws Exception {
        TopicPartition topicPartition = new TopicPartition(topic, partition);
        return admin.listOffsets(Map.of(topicPartition, OffsetSpec.latest()))
            .partitionResult(topicPartition).get(20, TimeUnit.SECONDS).offset();
    }

    private static void createTopic(Admin admin, String topic, int count, long drainTimeoutMs) throws Exception {
        NewTopic newTopic = new NewTopic(topic, count, (short) 1).configs(Map.of(
            TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0",
            TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG, Long.toString(drainTimeoutMs)));
        admin.createTopics(List.of(newTopic)).all().get(20, TimeUnit.SECONDS);
        waitForCount(admin, topic, count);
    }

    private static TopicDescription describe(Admin admin, String topic) throws Exception {
        return admin.describeTopics(List.of(topic)).allTopicNames().get(20, TimeUnit.SECONDS).get(topic);
    }

    private static void waitForCount(Admin admin, String topic, int expected) throws Exception {
        TestUtils.waitForCondition(() -> describe(admin, topic).partitions().size() == expected,
            90000, "Expected " + expected + " physical partitions in " + topic);
    }

    private static void waitForDraining(Admin admin, String topic, int partition) throws Exception {
        TestUtils.waitForCondition(() -> {
            TopicDescription description = describe(admin, topic);
            return description.partitions().size() > partition && description.partitions().get(partition).isDraining();
        }, 30000, "Expected draining partition " + topic + "-" + partition);
    }
}
