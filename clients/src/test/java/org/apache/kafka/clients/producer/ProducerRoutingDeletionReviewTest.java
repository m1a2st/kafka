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

import org.apache.kafka.clients.ApiVersions;
import org.apache.kafka.clients.MockClient;
import org.apache.kafka.clients.producer.internals.BuiltInPartitioner;
import org.apache.kafka.clients.producer.internals.ProducerMetadata;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.internals.ClusterResourceListeners;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.ProduceResponse;
import org.apache.kafka.common.requests.RequestTestUtils;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.LogContext;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProducerRoutingDeletionReviewTest {
    private static final String TOPIC = "producer-routing-deletion-review";
    private static final Uuid TOPIC_ID = Uuid.randomUuid();
    private static final Node BROKER = new Node(0, "localhost", 9092);
    private static final byte[] KEY = "abc".getBytes(StandardCharsets.UTF_8);
    private static final byte[] VALUE = new byte[] {1, 2, 3};

    @Test
    void testKeyedSendRehashesToActivePartitionAfterDrain() throws Exception {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            // Kafka's positive murmur2 hash of "abc" is 479470107: %4 = 3, %2 = 1.
            assertEquals(3, env.send(new ProducerRecord<>(TOPIC, KEY, VALUE)).partition());

            env.updateActiveCount(2);

            assertEquals(1, env.send(new ProducerRecord<>(TOPIC, KEY, VALUE)).partition());
        }
    }

    @Test
    void testUnkeyedSendsConvergeToTheOnlyActivePartition() throws Exception {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            env.send(new ProducerRecord<>(TOPIC, VALUE));
            env.updateActiveCount(1);

            for (int i = 0; i < 8; i++) {
                assertEquals(0, env.send(new ProducerRecord<>(TOPIC, VALUE)).partition());
            }
        }
    }

    @Test
    void testExplicitDrainingPartitionIsWrittenDuringTheWriteGracePeriod() throws Exception {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            env.updateActiveCount(2);

            // The records name draining partitions. The producer sends them there, and the leader still accepts writes.
            assertEquals(3, env.send(new ProducerRecord<>(TOPIC, 3, KEY, VALUE)).partition());
            assertEquals(2, env.send(new ProducerRecord<>(TOPIC, 2, null, VALUE)).partition());

            // Records without a partition are still routed over the active partitions only.
            assertEquals(1, env.send(new ProducerRecord<>(TOPIC, KEY, VALUE)).partition());
            assertEquals(0, env.send(new ProducerRecord<>(TOPIC, 0, KEY, VALUE)).partition());
            assertEquals(List.of(0, 1), partitionIds(env.producer.partitionsFor(TOPIC)));
        }
    }

    @Test
    void testExplicitDrainingPartitionDoesNotWaitForMetadata() throws Exception {
        // A send that waited for the partition to appear in the routing view would block for max.block.ms.
        try (ProducerEnvironment env = new ProducerEnvironment(Map.of(ProducerConfig.MAX_BLOCK_MS_CONFIG, 60000))) {
            env.updateActiveCount(2);

            assertEquals(3, env.send(new ProducerRecord<>(TOPIC, 3, KEY, VALUE)).partition());
        }
    }

    @Test
    void testReopenedPartitionAcceptsAnExplicitSendAgain() throws Exception {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            env.updateActiveCount(2);
            assertEquals(2, env.producer.partitionsFor(TOPIC).size());

            env.updateActiveCount(3);

            assertEquals(3, env.producer.partitionsFor(TOPIC).size());
            assertEquals(2, env.send(new ProducerRecord<>(TOPIC, 2, KEY, VALUE)).partition());
        }
    }

    @Test
    void testPartitionsForListsOnlyActivePartitions() {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            assertEquals(List.of(0, 1, 2, 3), partitionIds(env.producer.partitionsFor(TOPIC)));

            env.updateActiveCount(3);
            assertEquals(List.of(0, 1, 2), partitionIds(env.producer.partitionsFor(TOPIC)));

            env.updateActiveCount(1);
            assertEquals(List.of(0), partitionIds(env.producer.partitionsFor(TOPIC)));

            env.updateActiveCount(4);
            assertEquals(List.of(0, 1, 2, 3), partitionIds(env.producer.partitionsFor(TOPIC)));
        }
    }

    @Test
    void testKeyedSendsHashOverTheActivePartitionCount() throws Exception {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            env.updateActiveCount(3);

            for (int i = 0; i < 20; i++) {
                byte[] key = ("key-" + i).getBytes(StandardCharsets.UTF_8);
                int partition = env.send(new ProducerRecord<>(TOPIC, key, VALUE)).partition();
                // hash(key) % activeCount, as the KIP specifies for a drain-aware producer.
                assertEquals(BuiltInPartitioner.partitionForKey(key, 3), partition);
                assertTrue(partition < 3);
            }
        }
    }

    @Test
    void testKeyReturnsToItsPartitionWhenTheDrainIsCancelled() throws Exception {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            assertEquals(3, env.send(new ProducerRecord<>(TOPIC, KEY, VALUE)).partition());
            env.updateActiveCount(2);
            assertEquals(1, env.send(new ProducerRecord<>(TOPIC, KEY, VALUE)).partition());

            env.updateActiveCount(4);

            assertEquals(3, env.send(new ProducerRecord<>(TOPIC, KEY, VALUE)).partition());
        }
    }

    @Test
    void testKeyedSendsUseTheRemainingCountAfterRemoval() throws Exception {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            env.updateCounts(2, 4);
            assertEquals(1, env.send(new ProducerRecord<>(TOPIC, KEY, VALUE)).partition());

            // The drained partitions are removed: the count that a keyed record hashes over does not change.
            env.updateCounts(2, 2);

            assertEquals(1, env.send(new ProducerRecord<>(TOPIC, KEY, VALUE)).partition());
            assertEquals(2, env.producer.partitionsFor(TOPIC).size());
        }
    }

    @Test
    void testUnkeyedSendsNeverSelectADrainingPartition() throws Exception {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            env.updateActiveCount(2);

            Set<Integer> selected = new HashSet<>();
            for (int i = 0; i < 30; i++)
                selected.add(env.send(new ProducerRecord<>(TOPIC, new byte[20000])).partition());

            // Each record exceeds the sticky limit, so the partitioner switches after every send.
            assertEquals(Set.of(0, 1), selected);
        }
    }

    @Test
    void testExplicitActivePartitionIsHonoredWhileTheTailDrains() throws Exception {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            env.updateActiveCount(2);

            assertEquals(0, env.send(new ProducerRecord<>(TOPIC, 0, KEY, VALUE)).partition());
            assertEquals(1, env.send(new ProducerRecord<>(TOPIC, 1, null, VALUE)).partition());
        }
    }

    @Test
    void testExplicitDrainingPartitionFailsWithTheRejectionOfItsLeaderOnceWritesAreFenced() {
        try (ProducerEnvironment env = new ProducerEnvironment(Map.of(ProducerConfig.RETRIES_CONFIG, 0))) {
            env.updateActiveCount(2);
            // The leader of a draining partition whose writes are fenced rejects data.
            env.prepareProduceResponse(Errors.NOT_LEADER_OR_FOLLOWER);

            ExecutionException failure = assertThrows(ExecutionException.class, () -> env.producer.send(
                new ProducerRecord<>(TOPIC, 2, KEY, VALUE)).get(5, TimeUnit.SECONDS));

            // The producer did not decide this itself: the record was sent, and the broker's answer fails it.
            assertInstanceOf(NotLeaderOrFollowerException.class, failure.getCause());
        }
    }

    @Test
    void testExplicitDrainingPartitionIsRetriedAfterTheRejectionOfItsLeader() throws Exception {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            env.updateActiveCount(2);
            // The first attempt is rejected like a write to a fenced partition; the retry is accepted, as it is
            // after the drain has been cancelled.
            env.prepareProduceResponse(Errors.NOT_LEADER_OR_FOLLOWER);
            env.prepareProduceResponse(Errors.NONE);

            RecordMetadata metadata = env.producer.send(new ProducerRecord<>(TOPIC, 2, KEY, VALUE)).get(5, TimeUnit.SECONDS);

            assertEquals(2, metadata.partition());
        }
    }

    @Test
    void testExplicitDrainingPartitionFailsAfterTheDeliveryTimeoutWhileWritesStayFenced() {
        try (ProducerEnvironment env = new ProducerEnvironment(Map.of(
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 1500,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 1000))) {
            env.updateActiveCount(2);
            for (int i = 0; i < 50; i++)
                env.prepareProduceResponse(Errors.NOT_LEADER_OR_FOLLOWER);

            ExecutionException failure = assertThrows(ExecutionException.class, () -> env.producer.send(
                new ProducerRecord<>(TOPIC, 2, KEY, VALUE)).get(10, TimeUnit.SECONDS));

            // Either the batch expires in the accumulator between two attempts, or the last rejection arrives after
            // the delivery timeout. In neither case did the producer wait for metadata of the partition.
            Throwable cause = failure.getCause();
            assertTrue(cause instanceof TimeoutException || cause instanceof NotLeaderOrFollowerException, "Got " + cause);
            assertFalse(String.valueOf(cause.getMessage()).contains("not present in metadata"), cause.getMessage());
        }
    }

    @Test
    void testExplicitRemovedPartitionFailsWithAMetadataTimeout() {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            env.updateCounts(3, 3);

            ExecutionException failure = assertThrows(ExecutionException.class, () -> env.producer.send(
                new ProducerRecord<>(TOPIC, 3, KEY, VALUE)).get(5, TimeUnit.SECONDS));

            // A removed partition is unknown to the producer, like a partition that never existed.
            TimeoutException timeout = assertInstanceOf(TimeoutException.class, failure.getCause());
            assertEquals("Partition 3 of topic " + TOPIC + " with partition count 3 is not present in metadata after 200 ms.",
                timeout.getMessage());
        }
    }

    @Test
    void testExplicitPartitionBeyondTheRetainedCountFailsWithAMetadataTimeoutWhileTheTailDrains() {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            env.updateActiveCount(2);

            ExecutionException failure = assertThrows(ExecutionException.class, () -> env.producer.send(
                new ProducerRecord<>(TOPIC, 4, KEY, VALUE)).get(5, TimeUnit.SECONDS));

            // Partitions 2 and 3 are draining and known; partition 4 does not exist.
            TimeoutException timeout = assertInstanceOf(TimeoutException.class, failure.getCause());
            assertEquals("Partition 4 of topic " + TOPIC + " with partition count 2 is not present in metadata after 200 ms.",
                timeout.getMessage());
        }
    }

    @Test
    void testExplicitPartitionThatWasDrainingAndIsRemovedFailsWithAMetadataTimeout() throws Exception {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            env.updateCounts(2, 4);
            assertEquals(3, env.send(new ProducerRecord<>(TOPIC, 3, KEY, VALUE)).partition());

            // The drained partitions are removed.
            env.updateCounts(2, 2);

            ExecutionException failure = assertThrows(ExecutionException.class, () -> env.producer.send(
                new ProducerRecord<>(TOPIC, 3, KEY, VALUE)).get(5, TimeUnit.SECONDS));
            assertInstanceOf(TimeoutException.class, failure.getCause());
        }
    }

    @Test
    void testRecreatedPartitionAcceptsSendsAgain() throws Exception {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            env.updateCounts(2, 4);
            env.updateCounts(2, 2);
            assertEquals(2, env.producer.partitionsFor(TOPIC).size());

            // CreatePartitions creates IDs 2 and 3 again.
            env.updateCounts(4, 4);

            assertEquals(3, env.send(new ProducerRecord<>(TOPIC, 3, KEY, VALUE)).partition());
            assertEquals(3, env.send(new ProducerRecord<>(TOPIC, KEY, VALUE)).partition());
        }
    }

    @Test
    void testSendFailsWhenNoPartitionIsRoutable() {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            // DeletePartitions always keeps partition 0. If a response marked every partition as draining,
            // the producer would treat the topic like one whose metadata is missing.
            env.updateActiveCount(0);

            ExecutionException failure = assertThrows(ExecutionException.class, () -> env.producer.send(
                new ProducerRecord<>(TOPIC, KEY, VALUE)).get(5, TimeUnit.SECONDS));

            TimeoutException timeout = assertInstanceOf(TimeoutException.class, failure.getCause());
            assertEquals("Topic " + TOPIC + " not present in metadata after 200 ms.", timeout.getMessage());
        }
    }

    @Test
    void testIgnoredKeysAreRoutedOverActivePartitionsOnly() throws Exception {
        try (ProducerEnvironment env = new ProducerEnvironment(
            Map.of(ProducerConfig.PARTITIONER_IGNORE_KEYS_CONFIG, true))) {
            env.updateActiveCount(2);

            Set<Integer> selected = new HashSet<>();
            for (int i = 0; i < 30; i++) {
                byte[] key = ("key-" + i).getBytes(StandardCharsets.UTF_8);
                selected.add(env.send(new ProducerRecord<>(TOPIC, key, new byte[20000])).partition());
            }

            assertEquals(Set.of(0, 1), selected);
        }
    }

    @Test
    void testRoundRobinPartitionerCyclesOverActivePartitionsOnly() {
        try (ProducerEnvironment env = new ProducerEnvironment();
             RoundRobinPartitioner partitioner = new RoundRobinPartitioner()) {
            env.updateActiveCount(3);
            Cluster routingView = env.metadata.fetch();

            List<Integer> selected = new ArrayList<>();
            for (int i = 0; i < 6; i++)
                selected.add(partitioner.partition(TOPIC, null, null, null, VALUE, routingView));

            // Two full cycles over the three active partitions, none over the draining one.
            assertEquals(Set.of(0, 1, 2), new HashSet<>(selected));
            assertEquals(new HashSet<>(selected.subList(0, 3)), new HashSet<>(selected.subList(3, 6)));
            assertEquals(3, new HashSet<>(selected.subList(0, 3)).size());
        }
    }

    @Test
    void testLingeringRecordIsDeliveredAfterItsPartitionStartsDraining() throws Exception {
        try (ProducerEnvironment env = new ProducerEnvironment(Map.of(ProducerConfig.LINGER_MS_CONFIG, 500))) {
            env.prepareProduceResponse();
            // The key hashes to partition 3 of 4. The record waits in the accumulator for linger.ms.
            Future<RecordMetadata> future = env.producer.send(new ProducerRecord<>(TOPIC, KEY, VALUE));

            // The write grace period starts before the batch is sent.
            env.updateActiveCount(2);

            RecordMetadata metadata = future.get(5, TimeUnit.SECONDS);
            assertEquals(3, metadata.partition(), "A record keeps the partition that was selected for it");
            // The next record with the same key is routed over the two active partitions.
            assertEquals(1, env.send(new ProducerRecord<>(TOPIC, KEY, VALUE)).partition());
        }
    }

    @Test
    void testFlushCompletesForARecordWhosePartitionStartsDraining() throws Exception {
        try (ProducerEnvironment env = new ProducerEnvironment(Map.of(
            ProducerConfig.LINGER_MS_CONFIG, 60000,
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000))) {
            env.prepareProduceResponse();
            Future<RecordMetadata> future = env.producer.send(new ProducerRecord<>(TOPIC, 3, KEY, VALUE));
            env.updateActiveCount(2);
            assertFalse(future.isDone(), "The record is still lingering");

            // flush() sends the batch to the leader of the draining partition and returns when it is acknowledged.
            env.producer.flush();

            assertTrue(future.isDone());
            assertEquals(3, future.get().partition());
        }
    }

    @Test
    void testCustomPartitionerSeesOnlyActivePartitions() throws Exception {
        CountingPartitioner.PARTITION_COUNTS.clear();
        try (ProducerEnvironment env = new ProducerEnvironment(
            Map.of(ProducerConfig.PARTITIONER_CLASS_CONFIG, CountingPartitioner.class.getName()))) {
            env.send(new ProducerRecord<>(TOPIC, KEY, VALUE));
            env.updateActiveCount(2);
            int partition = env.send(new ProducerRecord<>(TOPIC, KEY, VALUE)).partition();

            // A partitioner that takes the partition count from the cluster stays within the active range.
            assertEquals(List.of(4, 2), CountingPartitioner.PARTITION_COUNTS);
            assertEquals(1, partition);
        }
    }

    @Test
    void testLegacyMetadataKeepsEveryRetainedPartitionInTheHashRange() throws Exception {
        try (ProducerEnvironment env = new ProducerEnvironment()) {
            // The broker only speaks Metadata v13: the draining partitions cannot be told apart.
            env.updateLegacy(2);

            assertEquals(4, env.producer.partitionsFor(TOPIC).size());
            assertEquals(3, env.send(new ProducerRecord<>(TOPIC, KEY, VALUE)).partition());
        }
    }

    private static List<Integer> partitionIds(List<PartitionInfo> partitions) {
        return partitions.stream().map(PartitionInfo::partition).sorted().collect(Collectors.toList());
    }

    /**
     * A partitioner in the style of the pre-KIP-794 default: hash the key over the partitions of the cluster.
     */
    public static final class CountingPartitioner implements Partitioner {
        static final List<Integer> PARTITION_COUNTS = new CopyOnWriteArrayList<>();

        @Override
        public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
            int count = cluster.partitionsForTopic(topic).size();
            PARTITION_COUNTS.add(count);
            return BuiltInPartitioner.partitionForKey(keyBytes, count);
        }

        @Override
        public void close() {
        }

        @Override
        public void configure(Map<String, ?> configs) {
        }
    }

    private static final class ProducerEnvironment implements AutoCloseable {
        private final ProducerMetadata metadata;
        private final MockClient client;
        private final KafkaProducer<byte[], byte[]> producer;
        private int epoch = 1;

        private ProducerEnvironment() {
            this(Map.of());
        }

        private ProducerEnvironment(Map<String, Object> overrides) {
            metadata = new ProducerMetadata(0, 0, 60000, 60000,
                new LogContext(), new ClusterResourceListeners());
            metadata.add(TOPIC, Time.SYSTEM.milliseconds());
            client = new MockClient(Time.SYSTEM, metadata);
            updateActiveCount(4);
            ByteArraySerializer keySerializer = new ByteArraySerializer();
            ByteArraySerializer valueSerializer = new ByteArraySerializer();
            Map<String, Object> config = new HashMap<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false,
                ProducerConfig.MAX_BLOCK_MS_CONFIG, 200,
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 1000,
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 3000,
                ProducerConfig.LINGER_MS_CONFIG, 0));
            config.putAll(overrides);
            producer = new KafkaProducer<>(new ProducerConfig(ProducerConfig.appendSerializerToConfig(
                config, keySerializer, valueSerializer)), keySerializer, valueSerializer, metadata, client,
                Uuid.randomUuid(), null, new ApiVersions(), Time.SYSTEM);
        }

        private void updateActiveCount(int activeCount) {
            updateCounts(activeCount, 4);
        }

        private void updateCounts(int activeCount, int retainedCount) {
            client.updateMetadata(response(activeCount, retainedCount));
        }

        /**
         * Apply what a client receives that negotiated Metadata v13: no partition is marked as draining.
         */
        private void updateLegacy(int activeCount) {
            MetadataResponse response = response(activeCount, 4);
            client.updateMetadata(MetadataResponse.parse(
                MessageUtil.toByteBufferAccessor(response.data(), (short) 13), (short) 13));
        }

        private MetadataResponse response(int activeCount, int retainedCount) {
            int leaderEpoch = epoch++;
            List<MetadataResponse.PartitionMetadata> partitions = IntStream.range(0, retainedCount)
                .mapToObj(partition -> new MetadataResponse.PartitionMetadata(Errors.NONE,
                    new TopicPartition(TOPIC, partition), Optional.of(0), Optional.of(leaderEpoch),
                    List.of(0), List.of(0), List.of(), partition >= activeCount))
                .collect(Collectors.toList());
            return RequestTestUtils.metadataResponse(List.of(BROKER), "review-cluster", 0, List.of(
                new MetadataResponse.TopicMetadata(Errors.NONE, TOPIC, TOPIC_ID, false, partitions,
                    MetadataResponse.AUTHORIZED_OPERATIONS_OMITTED)));
        }

        private RecordMetadata send(ProducerRecord<byte[], byte[]> record) throws Exception {
            prepareProduceResponse();
            return producer.send(record).get(5, TimeUnit.SECONDS);
        }

        /**
         * Answer the next produce request with success for every partition that it contains.
         */
        private void prepareProduceResponse() {
            prepareProduceResponse(Errors.NONE);
        }

        /**
         * Answer the next produce request with the given result for every partition that it contains.
         */
        private void prepareProduceResponse(Errors error) {
            // Only the network is simulated. KafkaProducer, metadata, accumulator, partitioner,
            // sender, callback completion, and RecordMetadata are real production components.
            ProduceResponseData response = new ProduceResponseData();
            client.prepareResponse(request -> {
                if (!(request instanceof ProduceRequest))
                    return false;
                ProduceRequest produce = (ProduceRequest) request;
                produce.data().topicData().forEach(topic -> {
                    ProduceResponseData.TopicProduceResponse topicResponse = new ProduceResponseData.TopicProduceResponse()
                        .setName(TOPIC).setTopicId(topic.topicId());
                    topic.partitionData().forEach(partition -> topicResponse.partitionResponses().add(
                        new ProduceResponseData.PartitionProduceResponse().setIndex(partition.index())
                            .setErrorCode(error.code()).setBaseOffset(0).setLogStartOffset(0)));
                    response.responses().add(topicResponse);
                });
                return true;
            }, new ProduceResponse(response));
        }

        @Override
        public void close() {
            producer.close(Duration.ZERO);
        }
    }
}
