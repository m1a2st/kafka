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
package org.apache.kafka.clients.admin;

import kafka.server.ControllerServer;

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.PartitionDrainState;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.ThrottlingQuotaExceededException;
import org.apache.kafka.common.errors.TopicDeletionDisabledException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.message.DeletePartitionsRequestData;
import org.apache.kafka.common.message.DeletePartitionsRequestData.DeletePartitionsTopic;
import org.apache.kafka.common.message.DeletePartitionsResponseData.DeletePartitionsTopicResult;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.quota.ClientQuotaAlteration;
import org.apache.kafka.common.quota.ClientQuotaEntity;
import org.apache.kafka.common.requests.DeletePartitionsRequest;
import org.apache.kafka.common.requests.DeletePartitionsResponse;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.server.IntegrationTestUtils;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Timeout;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.clients.PartitionDeletionTestUtils.CHECK_INTERVAL_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.WAIT_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.assertFails;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.consume;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.createTopic;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.decreaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.describe;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.drainStates;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.increaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.partition;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.partitionCount;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.produce;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.producer;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.range;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.validateDecreaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.values;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForActive;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainStates;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForPartitionCount;
import static org.apache.kafka.common.PartitionDrainState.CONFIRMED;
import static org.apache.kafka.common.PartitionDrainState.NOT_DRAINING;
import static org.apache.kafka.common.PartitionDrainState.WRITE_GRACE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What the controller accepts and rejects in a DeletePartitions request, as an Admin client sees it.
 */
@ClusterTestDefaults(
    types = {Type.KRAFT},
    brokers = 1,
    serverProperties = {
        @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        @ClusterConfigProperty(key = "offsets.topic.replication.factor", value = "1"),
        @ClusterConfigProperty(key = "offsets.topic.num.partitions", value = "3"),
        @ClusterConfigProperty(key = "partition.drain.check.interval.ms", value = CHECK_INTERVAL_MS)
    }
)
public class DeletePartitionsValidationTest {
    private static final long LONG_MS = 3600000L;

    private static KafkaFutureResult request(Admin admin, String topic, int count, boolean validateOnly) {
        return new KafkaFutureResult(admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(count)),
            new DeletePartitionsOptions().validateOnly(validateOnly)));
    }

    private record KafkaFutureResult(DeletePartitionsResult result) {
        <T extends Throwable> T fails(Class<T> expected) {
            return assertFails(expected, result.all());
        }

        void succeeds() throws Exception {
            result.all().get(30, TimeUnit.SECONDS);
        }
    }

    private static List<PartitionDrainState> settledStates(ClusterInstance cluster, Admin admin, String topic) throws Exception {
        // Every broker has applied whatever the controller has written, so the description is current.
        cluster.ensureConsistentMetadata();
        return drainStates(admin, topic);
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testCountMustLeaveAtLeastOnePartitionAndBeADecrease(ClusterInstance cluster) throws Exception {
        String topic = "validation-count";
        try (Admin admin = cluster.admin()) {
            createTopic(admin, topic, 5, 1, LONG_MS, LONG_MS);
            for (boolean validateOnly : List.of(true, false)) {
                for (int count : List.of(0, -1, Integer.MIN_VALUE, 5, 6, Integer.MAX_VALUE)) {
                    InvalidPartitionsException e = request(admin, topic, count, validateOnly).fails(InvalidPartitionsException.class);
                    assertNotNull(e.getMessage(), "Count " + count);
                }
            }
            assertEquals(Collections.nCopies(5, NOT_DRAINING), settledStates(cluster, admin, topic));

            // Every count from one below the partition count down to one is a valid target.
            for (int count = 4; count >= 1; count--) {
                request(admin, topic, count, true).succeeds();
            }
            assertEquals(Collections.nCopies(5, NOT_DRAINING), settledStates(cluster, admin, topic));
            decreaseTo(admin, topic, 1);
            waitForDrainStates(admin, topic, NOT_DRAINING, WRITE_GRACE, WRITE_GRACE, WRITE_GRACE, WRITE_GRACE);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testCountRulesWhileADrainIsInProgress(ClusterInstance cluster) throws Exception {
        String topic = "validation-count-draining";
        try (Admin admin = cluster.admin()) {
            createTopic(admin, topic, 5, 1, LONG_MS, LONG_MS);
            decreaseTo(admin, topic, 3);
            waitForDrainStates(admin, topic, NOT_DRAINING, NOT_DRAINING, NOT_DRAINING, WRITE_GRACE, WRITE_GRACE);
            long fenceMs = partition(admin, topic, 4).drainWriteFenceMs().orElseThrow();
            long deadlineMs = partition(admin, topic, 4).drainDeadlineMs().orElseThrow();

            for (boolean validateOnly : List.of(true, false)) {
                // The target of the drain in progress: the request succeeds and changes nothing.
                request(admin, topic, 3, validateOnly).succeeds();
                // A target between the active and the retained count would reopen a partition.
                InvalidPartitionsException reopen = request(admin, topic, 4, validateOnly).fails(InvalidPartitionsException.class);
                assertTrue(reopen.getMessage().contains("CreatePartitions"), reopen.getMessage());
                // The retained count and anything above it is not a decrease, and zero is never valid.
                request(admin, topic, 5, validateOnly).fails(InvalidPartitionsException.class);
                request(admin, topic, 6, validateOnly).fails(InvalidPartitionsException.class);
                request(admin, topic, 0, validateOnly).fails(InvalidPartitionsException.class);
                request(admin, topic, -3, validateOnly).fails(InvalidPartitionsException.class);
            }
            // A lower target is valid while the drain is in progress.
            request(admin, topic, 2, true).succeeds();
            request(admin, topic, 1, true).succeeds();

            assertEquals(List.of(NOT_DRAINING, NOT_DRAINING, NOT_DRAINING, WRITE_GRACE, WRITE_GRACE),
                settledStates(cluster, admin, topic));
            for (int draining = 3; draining < 5; draining++) {
                TopicPartitionInfo info = partition(admin, topic, draining);
                assertEquals(fenceMs, info.drainWriteFenceMs().orElseThrow(), "A repeated request must not restart the drain");
                assertEquals(deadlineMs, info.drainDeadlineMs().orElseThrow());
            }

            // Extending the drain adds partitions with later times and leaves the others as they are.
            long extendedAfter = System.currentTimeMillis();
            decreaseTo(admin, topic, 1);
            waitForDrainStates(admin, topic, NOT_DRAINING, WRITE_GRACE, WRITE_GRACE, WRITE_GRACE, WRITE_GRACE);
            assertEquals(fenceMs, partition(admin, topic, 3).drainWriteFenceMs().orElseThrow());
            for (int added = 1; added < 3; added++) {
                long addedFenceMs = partition(admin, topic, added).drainWriteFenceMs().orElseThrow();
                assertTrue(addedFenceMs >= extendedAfter + LONG_MS && addedFenceMs >= fenceMs, "Write fence " + addedFenceMs);
            }
            // With one active partition left, nothing more can be deleted.
            request(admin, topic, 1, false).succeeds();
            request(admin, topic, 0, false).fails(InvalidPartitionsException.class);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testValidateOnlyStartsNoDrainAndReservesNothing(ClusterInstance cluster) throws Exception {
        String topic = "validation-validate-only";
        try (Admin admin = cluster.admin(); Producer<String, String> producer = producer(cluster)) {
            createTopic(admin, topic, 4, 1, 0L, 0L);
            produce(producer, topic, range(0, 4), "kept", 2);

            validateDecreaseTo(admin, topic, 2);
            validateDecreaseTo(admin, topic, 1);
            assertEquals(Collections.nCopies(4, NOT_DRAINING), settledStates(cluster, admin, topic));
            // The validated target is not reserved: the topic can still grow, after which the same validation
            // names a different set of partitions.
            increaseTo(admin, topic, 6);
            waitForActive(admin, topic, 6);
            validateDecreaseTo(admin, topic, 5);
            assertEquals(Collections.nCopies(6, NOT_DRAINING), settledStates(cluster, admin, topic));
            assertEquals(values("kept", 3, 2), consume(cluster, topic, 3, 2));

            // The same request without the option deletes.
            decreaseTo(admin, topic, 5);
            waitForPartitionCount(admin, topic, 5);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testCompactedTopicsNeedExplicitPermission(ClusterInstance cluster) throws Exception {
        try (Admin admin = cluster.admin()) {
            for (String policy : List.of("compact", "compact,delete", "delete,compact")) {
                String topic = "validation-" + policy.replace(',', '-');
                Map<String, String> configs = new HashMap<>();
                configs.put(TopicConfig.CLEANUP_POLICY_CONFIG, policy);
                configs.put(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, Long.toString(LONG_MS));
                createTopic(admin, new NewTopic(topic, 3, (short) 1).configs(configs));

                for (boolean validateOnly : List.of(true, false)) {
                    InvalidRequestException e = request(admin, topic, 2, validateOnly).fails(InvalidRequestException.class);
                    assertTrue(e.getMessage().contains("cleanup.policy") && e.getMessage().contains("AllowCompacted"), e.getMessage());
                    e = assertFails(InvalidRequestException.class, admin.deletePartitions(
                        Map.of(topic, PartitionsToDelete.decreaseTo(2).allowCompacted(false)),
                        new DeletePartitionsOptions().validateOnly(validateOnly)).all());
                    assertTrue(e.getMessage().contains(topic), e.getMessage());
                }
                assertEquals(Collections.nCopies(3, NOT_DRAINING), settledStates(cluster, admin, topic));

                // The flag acknowledges the loss of key state. It does not shorten the drain.
                admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(2).allowCompacted(true)),
                    new DeletePartitionsOptions().validateOnly(true)).all().get(30, TimeUnit.SECONDS);
                assertEquals(Collections.nCopies(3, NOT_DRAINING), settledStates(cluster, admin, topic));
                admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(2).allowCompacted(true)))
                    .all().get(30, TimeUnit.SECONDS);
                waitForDrainStates(admin, topic, NOT_DRAINING, NOT_DRAINING, WRITE_GRACE);

                // Every later request for the topic needs it again, but reopening is never affected.
                request(admin, topic, 1, false).fails(InvalidRequestException.class);
                request(admin, topic, 2, false).fails(InvalidRequestException.class);
                increaseTo(admin, topic, 3);
                waitForActive(admin, topic, 3);
            }
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testCleanupPolicyIsEvaluatedWhenTheRequestIsAccepted(ClusterInstance cluster) throws Exception {
        String topic = "validation-policy-change";
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        try (Admin admin = cluster.admin()) {
            createTopic(admin, topic, 4, 1, LONG_MS, LONG_MS);
            // With cleanup.policy=delete the flag has no effect.
            admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(3).allowCompacted(true)))
                .all().get(30, TimeUnit.SECONDS);
            waitForDrainStates(admin, topic, NOT_DRAINING, NOT_DRAINING, NOT_DRAINING, WRITE_GRACE);
            long deadlineMs = partition(admin, topic, 3).drainDeadlineMs().orElseThrow();

            admin.incrementalAlterConfigs(Map.of(resource, List.of(new AlterConfigOp(
                new ConfigEntry(TopicConfig.CLEANUP_POLICY_CONFIG, "compact"), AlterConfigOp.OpType.SET))))
                .all().get(30, TimeUnit.SECONDS);
            // The drain that was accepted is neither cancelled nor blocked by the new policy.
            assertEquals(List.of(NOT_DRAINING, NOT_DRAINING, NOT_DRAINING, WRITE_GRACE), settledStates(cluster, admin, topic));
            assertEquals(deadlineMs, partition(admin, topic, 3).drainDeadlineMs().orElseThrow());
            // A new request is checked against the new policy, including one that only repeats the target.
            request(admin, topic, 2, false).fails(InvalidRequestException.class);
            request(admin, topic, 3, false).fails(InvalidRequestException.class);
            request(admin, topic, 3, true).fails(InvalidRequestException.class);

            admin.incrementalAlterConfigs(Map.of(resource, List.of(new AlterConfigOp(
                new ConfigEntry(TopicConfig.CLEANUP_POLICY_CONFIG, ""), AlterConfigOp.OpType.DELETE))))
                .all().get(30, TimeUnit.SECONDS);
            cluster.ensureConsistentMetadata();
            decreaseTo(admin, topic, 2);
            waitForDrainStates(admin, topic, NOT_DRAINING, NOT_DRAINING, WRITE_GRACE, WRITE_GRACE);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, serverProperties = {
        @ClusterConfigProperty(key = "log.cleanup.policy", value = "compact")
    })
    @Timeout(240)
    public void testCleanupPolicyOfTheClusterAppliesToTopicsWithoutOverride(ClusterInstance cluster) throws Exception {
        String inherits = "validation-policy-inherited";
        String overrides = "validation-policy-overridden";
        try (Admin admin = cluster.admin()) {
            createTopic(admin, new NewTopic(inherits, 3, (short) 1).configs(Map.of(
                TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, Long.toString(LONG_MS))));
            createTopic(admin, new NewTopic(overrides, 3, (short) 1).configs(Map.of(
                TopicConfig.CLEANUP_POLICY_CONFIG, "delete",
                TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, Long.toString(LONG_MS))));

            for (boolean validateOnly : List.of(true, false)) {
                InvalidRequestException e = request(admin, inherits, 1, validateOnly).fails(InvalidRequestException.class);
                assertTrue(e.getMessage().contains("compact"), e.getMessage());
            }
            assertEquals(Collections.nCopies(3, NOT_DRAINING), settledStates(cluster, admin, inherits));
            admin.deletePartitions(Map.of(
                inherits, PartitionsToDelete.decreaseTo(1).allowCompacted(true),
                overrides, PartitionsToDelete.decreaseTo(1))).all().get(30, TimeUnit.SECONDS);
            waitForDrainStates(admin, inherits, NOT_DRAINING, WRITE_GRACE, WRITE_GRACE);
            waitForDrainStates(admin, overrides, NOT_DRAINING, WRITE_GRACE, WRITE_GRACE);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testInternalTopicsAreProtected(ClusterInstance cluster) throws Exception {
        try (Admin admin = cluster.admin()) {
            // The offsets topic is created with three partitions when a group is first looked up.
            TestUtils.waitForCondition(() -> {
                admin.listConsumerGroupOffsets("validation-group").partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS);
                return admin.listTopics(new ListTopicsOptions().listInternal(true)).names().get(30, TimeUnit.SECONDS)
                    .contains("__consumer_offsets");
            }, WAIT_MS, "The offsets topic was not created");
            waitForActive(admin, "__consumer_offsets", 3);
            // Remote log metadata is kept in a topic that clients can also create.
            createTopic(admin, "__remote_log_metadata", 3, 1, 0L, 0L);

            for (boolean validateOnly : List.of(true, false)) {
                for (String topic : List.of("__consumer_offsets", "__transaction_state", "__share_group_state",
                        "__remote_log_metadata")) {
                    InvalidTopicException e = request(admin, topic, 1, validateOnly).fails(InvalidTopicException.class);
                    assertTrue(e.getMessage().contains(topic), e.getMessage());
                    // The topic is protected whatever the request asks for.
                    request(admin, topic, 0, validateOnly).fails(InvalidTopicException.class);
                    assertFails(InvalidTopicException.class, admin.deletePartitions(
                        Map.of(topic, PartitionsToDelete.decreaseTo(1).allowCompacted(true)),
                        new DeletePartitionsOptions().validateOnly(validateOnly)).all());
                }
            }
            assertEquals(Collections.nCopies(3, NOT_DRAINING), settledStates(cluster, admin, "__consumer_offsets"));
            assertEquals(Collections.nCopies(3, NOT_DRAINING), settledStates(cluster, admin, "__remote_log_metadata"));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testUnknownAndUnrepresentableTopics(ClusterInstance cluster) throws Exception {
        String existing = "validation-existing";
        try (Admin admin = cluster.admin()) {
            createTopic(admin, existing, 3, 1, LONG_MS, LONG_MS);
            for (boolean validateOnly : List.of(true, false)) {
                request(admin, "validation-no-such-topic", 1, validateOnly).fails(UnknownTopicOrPartitionException.class);
                request(admin, "validation-no-such-topic", 0, validateOnly).fails(UnknownTopicOrPartitionException.class);
            }

            // A name that cannot be written into a request fails by itself; the other topics are still submitted.
            Map<String, PartitionsToDelete> request = new HashMap<>();
            request.put("", PartitionsToDelete.decreaseTo(1));
            request.put(existing, PartitionsToDelete.decreaseTo(2));
            request.put("validation-no-such-topic", PartitionsToDelete.decreaseTo(2));
            DeletePartitionsResult result = admin.deletePartitions(request);
            assertFails(InvalidTopicException.class, result.values().get(""));
            assertFails(UnknownTopicOrPartitionException.class, result.values().get("validation-no-such-topic"));
            assertNull(result.values().get(existing).get(30, TimeUnit.SECONDS));
            waitForDrainStates(admin, existing, NOT_DRAINING, NOT_DRAINING, WRITE_GRACE);

            // A deleted topic is unknown as well.
            admin.deleteTopics(List.of(existing)).all().get(30, TimeUnit.SECONDS);
            request(admin, existing, 1, false).fails(UnknownTopicOrPartitionException.class);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testDuplicateTopicInOneRequestIsRejectedByItself(ClusterInstance cluster) throws Exception {
        String duplicate = "validation-duplicate";
        String other = "validation-duplicate-other";
        try (Admin admin = cluster.admin()) {
            createTopic(admin, duplicate, 3, 1, LONG_MS, LONG_MS);
            createTopic(admin, other, 3, 1, LONG_MS, LONG_MS);

            for (boolean validateOnly : List.of(true, false)) {
                DeletePartitionsRequestData data = new DeletePartitionsRequestData().setTimeoutMs(30000).setValidateOnly(validateOnly);
                data.topics().add(new DeletePartitionsTopic().setName(duplicate).setCount(2));
                data.topics().add(new DeletePartitionsTopic().setName(other).setCount(1));
                data.topics().add(new DeletePartitionsTopic().setName(duplicate).setCount(1));
                assertEquals(3, data.topics().size());
                DeletePartitionsResponse response = IntegrationTestUtils.connectAndReceive(
                    new DeletePartitionsRequest.Builder(data).build(), cluster.brokerBoundPorts().get(0));

                Map<String, DeletePartitionsTopicResult> results = new HashMap<>();
                response.data().results().forEach(result -> assertNull(results.put(result.name(), result), "Two results for " + result.name()));
                assertEquals(2, results.size());
                assertEquals(Errors.INVALID_REQUEST.code(), results.get(duplicate).errorCode());
                assertNotNull(results.get(duplicate).errorMessage());
                assertEquals(Errors.NONE.code(), results.get(other).errorCode());
                assertEquals(Collections.nCopies(3, NOT_DRAINING), settledStates(cluster, admin, duplicate));
                assertEquals(validateOnly ? Collections.nCopies(3, NOT_DRAINING) : List.of(NOT_DRAINING, WRITE_GRACE, WRITE_GRACE),
                    settledStates(cluster, admin, other));
            }
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testErrorCodesOfTheProtocol(ClusterInstance cluster) throws Exception {
        try (Admin admin = cluster.admin()) {
            createTopic(admin, "protocol-valid", 3, 1, LONG_MS, LONG_MS);
            createTopic(admin, "protocol-count", 3, 1, LONG_MS, LONG_MS);
            createTopic(admin, new NewTopic("protocol-compacted", 3, (short) 1).configs(Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, "compact")));

            DeletePartitionsRequestData data = new DeletePartitionsRequestData().setTimeoutMs(30000);
            data.topics().add(new DeletePartitionsTopic().setName("protocol-valid").setCount(2));
            data.topics().add(new DeletePartitionsTopic().setName("protocol-count").setCount(3));
            data.topics().add(new DeletePartitionsTopic().setName("protocol-compacted").setCount(1));
            data.topics().add(new DeletePartitionsTopic().setName("protocol-unknown").setCount(1));
            data.topics().add(new DeletePartitionsTopic().setName("__transaction_state").setCount(1));
            DeletePartitionsResponse response = IntegrationTestUtils.connectAndReceive(
                new DeletePartitionsRequest.Builder(data).build(), cluster.brokerBoundPorts().get(0));

            Map<String, Errors> errors = new HashMap<>();
            response.data().results().forEach(result -> errors.put(result.name(), Errors.forCode(result.errorCode())));
            assertEquals(Map.of(
                "protocol-valid", Errors.NONE,
                "protocol-count", Errors.INVALID_PARTITIONS,
                "protocol-compacted", Errors.INVALID_REQUEST,
                "protocol-unknown", Errors.UNKNOWN_TOPIC_OR_PARTITION,
                "__transaction_state", Errors.INVALID_TOPIC_EXCEPTION), errors);
            for (DeletePartitionsTopicResult result : response.data().results()) {
                if (result.errorCode() == Errors.NONE.code()) {
                    assertNull(result.errorMessage());
                } else if (result.errorCode() != Errors.UNKNOWN_TOPIC_OR_PARTITION.code()) {
                    assertNotNull(result.errorMessage(), result.name());
                }
            }
            // The topic that passed is draining although others in the request failed.
            waitForDrainStates(admin, "protocol-valid", NOT_DRAINING, NOT_DRAINING, WRITE_GRACE);
            assertEquals(Collections.nCopies(3, NOT_DRAINING), settledStates(cluster, admin, "protocol-count"));
            assertEquals(Collections.nCopies(3, NOT_DRAINING), settledStates(cluster, admin, "protocol-compacted"));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testMutationQuotaChargesThePartitionsAddedToTheDrain(ClusterInstance cluster) throws Exception {
        String large = "validation-quota-large";
        String small = "validation-quota-small";
        String clientId = "validation-throttled-admin";
        Map<String, Object> throttledConfig = Map.of(AdminClientConfig.CLIENT_ID_CONFIG, clientId);
        DeletePartitionsOptions noRetry = new DeletePartitionsOptions().retryOnQuotaViolation(false);
        // A client that is told to back off delays its next request by itself. Each request below is sent by
        // its own client, all with the same client ID, so that it is the controller that decides.
        try (Admin admin = cluster.admin();
             Admin first = cluster.admin(throttledConfig);
             Admin second = cluster.admin(throttledConfig);
             Admin validating = cluster.admin(throttledConfig);
             Admin repeating = cluster.admin(throttledConfig);
             Admin impatient = cluster.admin(throttledConfig);
             Admin patient = cluster.admin(throttledConfig)) {
            createTopic(admin, large, 41, 1, LONG_MS, LONG_MS);
            createTopic(admin, small, 3, 1, LONG_MS, LONG_MS);
            admin.alterClientQuotas(List.of(new ClientQuotaAlteration(
                new ClientQuotaEntity(Map.of(ClientQuotaEntity.CLIENT_ID, clientId)),
                List.of(new ClientQuotaAlteration.Op("controller_mutation_rate", 2.0))))).all().get(30, TimeUnit.SECONDS);
            for (ControllerServer controller : cluster.controllers().values()) {
                TestUtils.waitForCondition(() -> controller.quotaManagers().controllerMutation().quota("ANONYMOUS", clientId).bound() == 2.0,
                    WAIT_MS, "The mutation quota did not reach the controller");
            }

            // The first request is accepted and uses up far more than the quota allows for the next seconds:
            // forty partitions at two per second.
            first.deletePartitions(Map.of(large, PartitionsToDelete.decreaseTo(1)), noRetry).all().get(30, TimeUnit.SECONDS);

            ThrottlingQuotaExceededException e = assertFails(ThrottlingQuotaExceededException.class,
                second.deletePartitions(Map.of(small, PartitionsToDelete.decreaseTo(1)), noRetry).all());
            assertTrue(e.throttleTimeMs() > 0, "The exception must say how long to wait");
            // A validation is subject to the quota as well.
            assertFails(ThrottlingQuotaExceededException.class,
                validating.deletePartitions(Map.of(small, PartitionsToDelete.decreaseTo(1)),
                    new DeletePartitionsOptions().validateOnly(true).retryOnQuotaViolation(false)).all());
            // Repeating the target of the drain in progress adds no partition and is not charged.
            repeating.deletePartitions(Map.of(large, PartitionsToDelete.decreaseTo(1)), noRetry).all().get(30, TimeUnit.SECONDS);
            // With retries, a request whose deadline is too short fails with the same exception.
            ThrottlingQuotaExceededException expired = assertFails(ThrottlingQuotaExceededException.class,
                impatient.deletePartitions(Map.of(small, PartitionsToDelete.decreaseTo(1)),
                    new DeletePartitionsOptions().retryOnQuotaViolation(true).timeoutMs(500)).all());
            assertTrue(expired.throttleTimeMs() > 0);
            assertEquals(Collections.nCopies(3, NOT_DRAINING), settledStates(cluster, admin, small));

            // By default the client waits and tries again until the request is accepted.
            patient.deletePartitions(Map.of(small, PartitionsToDelete.decreaseTo(1))).all().get(90, TimeUnit.SECONDS);
            waitForDrainStates(admin, small, NOT_DRAINING, WRITE_GRACE, WRITE_GRACE);
            assertEquals(41, partitionCount(admin, large));
            assertEquals(WRITE_GRACE, partition(admin, large, 40).drainState());
            assertEquals(NOT_DRAINING, partition(admin, large, 0).drainState());
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testDrainIntervalsAreNotNegativeAndSaturate(ClusterInstance cluster) throws Exception {
        String topic = "validation-intervals";
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        ConfigResource clusterDefault = new ConfigResource(ConfigResource.Type.BROKER, "");
        try (Admin admin = cluster.admin()) {
            for (String config : List.of(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG)) {
                assertFails(InvalidConfigurationException.class, admin.createTopics(List.of(
                    new NewTopic("validation-negative", 2, (short) 1).configs(Map.of(config, "-1")))).all());
            }
            // Neither interval has an upper bound.
            createTopic(admin, topic, 4, 1, Long.MAX_VALUE, Long.MAX_VALUE);
            for (String config : List.of(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG)) {
                assertFails(InvalidConfigurationException.class, admin.incrementalAlterConfigs(Map.of(resource, List.of(
                    new AlterConfigOp(new ConfigEntry(config, "-1"), AlterConfigOp.OpType.SET)))).all());
                assertFails(ApiException.class, admin.incrementalAlterConfigs(Map.of(clusterDefault, List.of(
                    new AlterConfigOp(new ConfigEntry(config, "-1"), AlterConfigOp.OpType.SET)))).all());
            }

            // The sums of the acceptance time and the intervals stop at the largest value instead of wrapping
            // around: the partition stays in its grace period until it is reopened or the topic is deleted.
            decreaseTo(admin, topic, 3);
            waitForDrainStates(admin, topic, NOT_DRAINING, NOT_DRAINING, NOT_DRAINING, WRITE_GRACE);
            assertEquals(Long.MAX_VALUE, partition(admin, topic, 3).drainWriteFenceMs().orElseThrow());
            assertEquals(Long.MAX_VALUE, partition(admin, topic, 3).drainDeadlineMs().orElseThrow());

            // Without a grace period and with the largest drain interval, the writes are fenced at once and the
            // deadline never comes.
            admin.incrementalAlterConfigs(Map.of(resource, List.of(new AlterConfigOp(
                new ConfigEntry(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG, "0"), AlterConfigOp.OpType.SET))))
                .all().get(30, TimeUnit.SECONDS);
            cluster.ensureConsistentMetadata();
            long extendedAfter = System.currentTimeMillis();
            decreaseTo(admin, topic, 2);
            waitForDrainStates(admin, topic, NOT_DRAINING, NOT_DRAINING, CONFIRMED, WRITE_GRACE);
            TopicPartitionInfo fenced = partition(admin, topic, 2);
            assertTrue(fenced.drainWriteFenceMs().orElseThrow() >= extendedAfter && fenced.drainWriteFenceMs().orElseThrow() <= System.currentTimeMillis());
            assertEquals(Long.MAX_VALUE, fenced.drainDeadlineMs().orElseThrow());
            increaseTo(admin, topic, 4);
            waitForActive(admin, topic, 4);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2, serverProperties = {
        @ClusterConfigProperty(key = "delete.topic.enable", value = "false")
    })
    @Timeout(240)
    public void testDisabledTopicDeletionDisablesPartitionDeletion(ClusterInstance cluster) throws Exception {
        String topic = "validation-deletion-disabled";
        try (Admin admin = cluster.admin()) {
            createTopic(admin, topic, 3, 1, 0L, 0L);
            for (boolean validateOnly : List.of(true, false)) {
                request(admin, topic, 1, validateOnly).fails(TopicDeletionDisabledException.class);
                // The switch is evaluated before the request reaches any other check.
                request(admin, topic, 0, validateOnly).fails(TopicDeletionDisabledException.class);
                request(admin, "validation-no-such-topic", 1, validateOnly).fails(TopicDeletionDisabledException.class);
                request(admin, "__consumer_offsets", 1, validateOnly).fails(TopicDeletionDisabledException.class);
            }
            assertEquals(Collections.nCopies(3, NOT_DRAINING), settledStates(cluster, admin, topic));
            // Growing the topic is not a deletion.
            increaseTo(admin, topic, 4);
            waitForActive(admin, topic, 4);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV1)
    @Timeout(240)
    public void testOlderMetadataVersionDoesNotSupportTheRequest(ClusterInstance cluster) throws Exception {
        String topic = "validation-metadata-version";
        try (Admin admin = cluster.admin(); Producer<String, String> producer = producer(cluster)) {
            createTopic(admin, topic, 3, 1, 0L, 0L);
            for (boolean validateOnly : List.of(true, false)) {
                request(admin, topic, 1, validateOnly).fails(UnsupportedVersionException.class);
                // The version is the first thing that the controller checks.
                request(admin, topic, 0, validateOnly).fails(UnsupportedVersionException.class);
                request(admin, "validation-no-such-topic", 1, validateOnly).fails(UnsupportedVersionException.class);
                request(admin, "__consumer_offsets", 1, validateOnly).fails(UnsupportedVersionException.class);
            }
            assertEquals(Collections.nCopies(3, NOT_DRAINING), settledStates(cluster, admin, topic));
            for (TopicPartitionInfo info : describe(admin, topic).partitions()) {
                assertTrue(info.drainWriteFenceMs().isEmpty() && info.drainDeadlineMs().isEmpty());
            }
            assertEquals(0L, produce(producer, topic, 2, "still-writable"));
            // The topic can still grow, to which the older version has no objection.
            increaseTo(admin, topic, 4);
            waitForActive(admin, topic, 4);
        }
    }
}
