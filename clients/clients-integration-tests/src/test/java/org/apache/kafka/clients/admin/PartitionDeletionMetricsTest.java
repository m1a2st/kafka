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

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.server.metrics.KafkaYammerMetrics;
import org.apache.kafka.test.TestUtils;

import com.yammer.metrics.core.Gauge;
import com.yammer.metrics.core.Meter;
import com.yammer.metrics.core.Metric;

import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.clients.PartitionDeletionTestUtils.CHECK_INTERVAL_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.WAIT_MS;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.createTopic;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.decreaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.describe;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.increaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.producer;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForActive;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainStates;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForPartitionCount;
import static org.apache.kafka.common.PartitionDrainState.CONFIRMED;
import static org.apache.kafka.common.PartitionDrainState.NOT_DRAINING;
import static org.apache.kafka.common.PartitionDrainState.WRITES_FENCED;
import static org.apache.kafka.common.PartitionDrainState.WRITE_GRACE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The controller metrics of partition deletion. The cluster has a single controller, so the metrics in the
 * registry of the test JVM are those of the active controller.
 */
@ClusterTestDefaults(
    types = {Type.KRAFT},
    brokers = 1,
    controllers = 1,
    serverProperties = {
        @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        @ClusterConfigProperty(key = "offsets.topic.replication.factor", value = "1"),
        @ClusterConfigProperty(key = "offsets.topic.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.replication.factor", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.min.isr", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "partition.drain.check.interval.ms", value = CHECK_INTERVAL_MS)
    }
)
public class PartitionDeletionMetricsTest {
    private static final String DRAINING = "DrainingPartitionCount";
    private static final String PENDING = "PendingDrainRemovals";
    private static final String COMPLETED = "DrainCompletedTotal";
    private static final long LONG_MS = 3600000L;

    private static Metric controllerMetric(String name) {
        return KafkaYammerMetrics.defaultRegistry().allMetrics().entrySet().stream()
            .filter(entry -> entry.getKey().getGroup().equals("kafka.controller") &&
                entry.getKey().getType().equals("KafkaController") && entry.getKey().getName().equals(name))
            .map(Map.Entry::getValue)
            .findFirst()
            .orElseThrow(() -> new AssertionError("The controller does not report the metric " + name));
    }

    private static int gauge(String name) {
        return ((Number) ((Gauge<?>) controllerMetric(name)).value()).intValue();
    }

    private static long completed() {
        return ((Meter) controllerMetric(COMPLETED)).count();
    }

    private static void waitForGauge(String name, int expected) throws Exception {
        TestUtils.waitForCondition(() -> gauge(name) == expected, WAIT_MS,
            () -> "Expected " + name + " to be " + expected + " but it is " + gauge(name));
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void testMetricsFollowTheDrains(ClusterInstance cluster) throws Exception {
        String inGrace = "metrics-grace";
        String waiting = "metrics-waiting";
        String blocked = "metrics-blocked";
        try (Admin admin = cluster.admin();
             Producer<String, String> transactional = producer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "metrics-transaction"))) {
            long completedBefore = completed();
            assertEquals(0, gauge(DRAINING));
            assertEquals(0, gauge(PENDING));
            createTopic(admin, inGrace, 3, 1, LONG_MS, LONG_MS);
            createTopic(admin, waiting, 3, 1, 0L, LONG_MS);
            createTopic(admin, blocked, 3, 1, 0L, 0L);
            transactional.initTransactions();
            transactional.beginTransaction();
            transactional.send(new ProducerRecord<>(blocked, 2, "key", "open")).get(30, TimeUnit.SECONDS);

            admin.deletePartitions(Map.of(
                inGrace, PartitionsToDelete.decreaseTo(1),
                waiting, PartitionsToDelete.decreaseTo(2),
                blocked, PartitionsToDelete.decreaseTo(1))).all().get(30, TimeUnit.SECONDS);
            waitForDrainStates(admin, inGrace, NOT_DRAINING, WRITE_GRACE, WRITE_GRACE);
            waitForDrainStates(admin, waiting, NOT_DRAINING, NOT_DRAINING, CONFIRMED);
            waitForDrainStates(admin, blocked, NOT_DRAINING, CONFIRMED, WRITES_FENCED);

            // Five partitions are draining. Two of them are fenced and past their deadline, and are kept by an
            // open transaction: one directly, and the one below it because removal starts at the highest ID.
            waitForGauge(DRAINING, 5);
            waitForGauge(PENDING, 2);
            assertEquals(completedBefore, completed());

            // The transaction ends and both are removed.
            transactional.abortTransaction();
            waitForPartitionCount(admin, blocked, 1);
            waitForGauge(DRAINING, 3);
            waitForGauge(PENDING, 0);
            TestUtils.waitForCondition(() -> completed() == completedBefore + 2, WAIT_MS,
                () -> "Expected two completed removals but the controller counted " + (completed() - completedBefore));

            // A drain that is cancelled is not a completed removal.
            increaseTo(admin, waiting, 3);
            waitForActive(admin, waiting, 3);
            waitForGauge(DRAINING, 2);

            // Neither are the drains of a topic that is deleted.
            admin.deleteTopics(List.of(inGrace)).all().get(30, TimeUnit.SECONDS);
            TestUtils.waitForCondition(() -> {
                try {
                    describe(admin, inGrace);
                    return false;
                } catch (ExecutionException e) {
                    return e.getCause() instanceof UnknownTopicOrPartitionException;
                }
            }, WAIT_MS, "The topic must be deleted");
            waitForGauge(DRAINING, 0);
            assertEquals(0, gauge(PENDING));
            assertEquals(completedBefore + 2, completed());

            // A removal without waiting times is counted when it is done.
            createTopic(admin, "metrics-immediate", 4, 1, 0L, 0L);
            decreaseTo(admin, "metrics-immediate", 1);
            waitForPartitionCount(admin, "metrics-immediate", 1);
            TestUtils.waitForCondition(() -> completed() == completedBefore + 5, WAIT_MS,
                () -> "Expected five completed removals but the controller counted " + (completed() - completedBefore));
            waitForGauge(DRAINING, 0);
            waitForGauge(PENDING, 0);
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(300)
    public void testPendingRemovalsCountOnlyFencedPartitionsPastTheirDeadline(ClusterInstance cluster) throws Exception {
        String topic = "metrics-pending";
        try (Admin admin = cluster.admin();
             Producer<String, String> transactional = producer(cluster, Map.of(
                 ProducerConfig.TRANSACTIONAL_ID_CONFIG, "metrics-pending-transaction"))) {
            createTopic(admin, topic, 2, 1, 5000L, 5000L);
            transactional.initTransactions();
            transactional.beginTransaction();
            transactional.send(new ProducerRecord<>(topic, 1, "key", "open")).get(30, TimeUnit.SECONDS);

            decreaseTo(admin, topic, 1);
            waitForDrainStates(admin, topic, NOT_DRAINING, WRITE_GRACE);
            long deadlineMs = describe(admin, topic).partitions().get(1).drainDeadlineMs().orElseThrow();
            waitForGauge(DRAINING, 1);
            // Neither the grace period nor the drain interval makes the partition a pending removal.
            assertEquals(0, gauge(PENDING));
            waitForDrainStates(admin, topic, NOT_DRAINING, WRITES_FENCED);
            if (System.currentTimeMillis() < deadlineMs - 1000) {
                assertEquals(0, gauge(PENDING), "A fenced partition is not a pending removal before its deadline");
            }

            // Once the deadline has passed, it is one, for as long as the transaction keeps it.
            waitForGauge(PENDING, 1);
            assertTrue(System.currentTimeMillis() >= deadlineMs, "The partition was counted as a pending removal before its deadline");
            assertEquals(1, gauge(DRAINING));

            transactional.commitTransaction();
            waitForPartitionCount(admin, topic, 1);
            waitForGauge(PENDING, 0);
            waitForGauge(DRAINING, 0);
        }
    }
}
