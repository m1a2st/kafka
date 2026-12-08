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

package org.apache.kafka.controller.metrics;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.metadata.BrokerRegistration;
import org.apache.kafka.server.common.TopicIdPartition;

import com.yammer.metrics.core.Gauge;
import com.yammer.metrics.core.Meter;
import com.yammer.metrics.core.MetricName;
import com.yammer.metrics.core.MetricsRegistry;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

public class ControllerMetadataMetricsTest {
    @Test
    public void testMetricNames() {
        MetricsRegistry registry = new MetricsRegistry();
        try {
            try (ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(registry))) {
                metrics.addBrokerRegistrationStateMetric(0);
                metrics.setBrokerRegistrationState(
                    1,
                    brokerRegistration(false, false)
                );
                metrics.addBrokerRegistrationStateMetric(1);
                metrics.setBrokerRegistrationState(
                    2,
                    brokerRegistration(false, false)
                );
                ControllerMetricsTestUtils.assertMetricsForTypeEqual(registry, "kafka.controller:",
                    Set.of(
                        "kafka.controller:type=KafkaController,name=ActiveBrokerCount",
                        "kafka.controller:type=KafkaController,name=FencedBrokerCount",
                        "kafka.controller:type=KafkaController,name=ControlledShutdownBrokerCount",
                        "kafka.controller:type=KafkaController,name=BrokerRegistrationState,broker=0",
                        "kafka.controller:type=KafkaController,name=BrokerRegistrationState,broker=1",
                        "kafka.controller:type=KafkaController,name=GlobalPartitionCount",
                        "kafka.controller:type=KafkaController,name=GlobalTopicCount",
                        "kafka.controller:type=KafkaController,name=MetadataErrorCount",
                        "kafka.controller:type=KafkaController,name=OfflinePartitionsCount",
                        "kafka.controller:type=KafkaController,name=DrainingPartitionCount",
                        "kafka.controller:type=KafkaController,name=PendingDrainRemovals",
                        "kafka.controller:type=KafkaController,name=DrainCompletedTotal",
                        "kafka.controller:type=KafkaController,name=PreferredReplicaImbalanceCount",
                        "kafka.controller:type=KafkaController,name=IgnoredStaticVoters",
                        "kafka.controller:type=ControllerStats,name=UncleanLeaderElectionsPerSec",
                        "kafka.controller:type=ControllerStats,name=ElectionFromEligibleLeaderReplicasPerSec"
                    ));
            }
            ControllerMetricsTestUtils.assertMetricsForTypeEqual(registry, "kafka.controller:",
                    Set.of());
        } finally {
            registry.shutdown();
        }
    }

    @Test
    public void testMetadataErrorCount() {
        MetricsRegistry registry = new MetricsRegistry();
        try (ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(registry))) {
            @SuppressWarnings("unchecked")
            Gauge<Integer> metadataErrorCount = (Gauge<Integer>) registry
                    .allMetrics()
                    .get(metricName("KafkaController", "MetadataErrorCount"));
            assertEquals(0, metadataErrorCount.value());
            metrics.incrementMetadataErrorCount();
            assertEquals(1, metadataErrorCount.value());
        } finally {
            registry.shutdown();
        }
    }

    private static MetricName metricName(String type, String name) {
        String mBeanName = String.format("kafka.controller:type=%s,name=%s", type, name);
        return new MetricName("kafka.controller", type, name, null, mBeanName);
    }

    private static MetricName metricName(String type, String name, String scope) {
        String mBeanName = String.format("kafka.controller:type=%s,name=%s,%s", type, name, scope);
        return new MetricName("kafka.controller", type, name, scope, mBeanName);
    }

    private void testIntGaugeMetric(
        Function<ControllerMetadataMetrics, Integer> metricsGetter,
        Function<MetricsRegistry, Integer> registryGetter,
        BiConsumer<ControllerMetadataMetrics, Integer> setter,
        BiConsumer<ControllerMetadataMetrics, Integer> incrementer
    ) {
        MetricsRegistry registry = new MetricsRegistry();
        try (ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(registry))) {
            assertEquals(0, metricsGetter.apply(metrics));
            assertEquals(0, registryGetter.apply(registry));
            setter.accept(metrics, 123);
            assertEquals(123, metricsGetter.apply(metrics));
            assertEquals(123, registryGetter.apply(registry));
            incrementer.accept(metrics, 123);
            assertEquals(246, metricsGetter.apply(metrics));
            assertEquals(246, registryGetter.apply(registry));
            incrementer.accept(metrics, -246);
            assertEquals(0, metricsGetter.apply(metrics));
            assertEquals(0, registryGetter.apply(registry));
        } finally {
            registry.shutdown();
        }
    }

    @SuppressWarnings("unchecked") // suppress warning about Gauge typecast
    @Test
    public void testFencedBrokerMetric() {
        testIntGaugeMetric(
            m -> m.fencedBrokerCount(),
            registry -> ((Gauge<Integer>) registry.allMetrics().
                    get(metricName("KafkaController", "FencedBrokerCount"))).value(),
            (m, v) -> m.setFencedBrokerCount(v),
            (m, v) -> m.addToFencedBrokerCount(v)
        );
    }

    @SuppressWarnings("unchecked") // suppress warning about Gauge typecast
    @Test
    public void testActiveBrokerCountMetric() {
        testIntGaugeMetric(
            m -> m.activeBrokerCount(),
            registry -> ((Gauge<Integer>) registry.allMetrics().
                    get(metricName("KafkaController", "ActiveBrokerCount"))).value(),
            (m, v) -> m.setActiveBrokerCount(v),
            (m, v) -> m.addToActiveBrokerCount(v)
        );
    }

    @SuppressWarnings("unchecked") // suppress warning about Gauge typecast
    @Test
    public void testControlledShutdownCountMetric() {
        testIntGaugeMetric(
            m -> m.controlledShutdownBrokerCount(),
            registry -> ((Gauge<Integer>) registry.allMetrics().
                    get(metricName("KafkaController", "ControlledShutdownBrokerCount"))).value(),
            (m, v) -> m.setControlledShutdownBrokerCount(v),
            (m, v) -> m.addToControlledShutdownBrokerCount(v)
        );
    }

    @SuppressWarnings("unchecked") // suppress warning about Gauge typecast
    @Test
    public void testBrokerRegistrationStateMetrics() {
        MetricsRegistry registry = new MetricsRegistry();
        try (ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(registry))) {
            int brokerId = 1;
            MetricName name = metricName("KafkaController", "BrokerRegistrationState", "broker=1");

            metrics.addBrokerRegistrationStateMetric(brokerId);
            Gauge<Integer> registrationState = (Gauge<Integer>) registry.allMetrics().get(name);

            metrics.setBrokerRegistrationState(brokerId, brokerRegistration(false, false));
            assertEquals(BrokerRegistrationState.ACTIVE.state(), registrationState.value());

            metrics.setBrokerRegistrationState(brokerId, brokerRegistration(true, false));
            assertEquals(BrokerRegistrationState.FENCED.state(), registrationState.value());

            metrics.setBrokerRegistrationState(brokerId, brokerRegistration(false, true));
            assertEquals(BrokerRegistrationState.CONTROLLED_SHUTDOWN.state(), registrationState.value());

            metrics.setBrokerRegistrationState(brokerId, null);
            assertEquals(BrokerRegistrationState.UNREGISTERED.state(), registrationState.value());
            assertNull(registry.allMetrics().get(name));
        } finally {
            registry.shutdown();
        }
    }

    private BrokerRegistration brokerRegistration(boolean fenced, boolean inControlledShutdown) {
        return new BrokerRegistration.Builder()
            .setFenced(fenced)
            .setInControlledShutdown(inControlledShutdown)
            .build();
    }

    @SuppressWarnings("unchecked") // suppress warning about Gauge typecast
    @Test
    public void testGlobalTopicCountMetric() {
        testIntGaugeMetric(
            m -> m.globalTopicCount(),
            registry -> ((Gauge<Integer>) registry.allMetrics().
                    get(metricName("KafkaController", "GlobalTopicCount"))).value(),
            (m, v) -> m.setGlobalTopicCount(v),
            (m, v) -> m.addToGlobalTopicCount(v)
        );
    }

    @SuppressWarnings("unchecked") // suppress warning about Gauge typecast
    @Test
    public void testGlobalPartitionCountMetric() {
        testIntGaugeMetric(
            m -> m.globalPartitionCount(),
            registry -> ((Gauge<Integer>) registry.allMetrics().
                    get(metricName("KafkaController", "GlobalPartitionCount"))).value(),
            (m, v) -> m.setGlobalPartitionCount(v),
            (m, v) -> m.addToGlobalPartitionCount(v)
        );
    }

    @SuppressWarnings("unchecked") // suppress warning about Gauge typecast
    @Test
    public void testOfflinePartitionCountMetric() {
        testIntGaugeMetric(
            m -> m.offlinePartitionCount(),
            registry -> ((Gauge<Integer>) registry.allMetrics().
                    get(metricName("KafkaController", "OfflinePartitionsCount"))).value(),
            (m, v) -> m.setOfflinePartitionCount(v),
            (m, v) -> m.addToOfflinePartitionCount(v)
        );
    }

    @SuppressWarnings("unchecked") // suppress warning about Gauge typecast
    @Test
    public void testPreferredReplicaImbalanceCountMetric() {
        testIntGaugeMetric(
            m -> m.preferredReplicaImbalanceCount(),
            registry -> ((Gauge<Integer>) registry.allMetrics().
                    get(metricName("KafkaController", "PreferredReplicaImbalanceCount"))).value(),
            (m, v) -> m.setPreferredReplicaImbalanceCount(v),
            (m, v) -> m.addToPreferredReplicaImbalanceCount(v)
        );
    }

    @SuppressWarnings("LocalVariableName")
    @Test
    public void testUpdateUncleanLeaderElection() {
        MetricsRegistry registry = new MetricsRegistry();
        try (ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(registry))) {
            Meter UncleanLeaderElectionsPerSec = (Meter) registry
                    .allMetrics()
                    .get(metricName("ControllerStats", "UncleanLeaderElectionsPerSec"));
            assertEquals(0, UncleanLeaderElectionsPerSec.count());
            metrics.updateUncleanLeaderElection(2);
            assertEquals(2, UncleanLeaderElectionsPerSec.count());
        } finally {
            registry.shutdown();
        }
    }

    @SuppressWarnings("LocalVariableName")
    @Test
    public void testUpdateElectionFromEligibleLeaderReplicasCount() {
        MetricsRegistry registry = new MetricsRegistry();
        try (ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(registry))) {
            Meter ElectionFromEligibleLeaderReplicasPerSec = (Meter) registry
                .allMetrics()
                .get(metricName("ControllerStats", "ElectionFromEligibleLeaderReplicasPerSec"));
            assertEquals(0, ElectionFromEligibleLeaderReplicasPerSec.count());
            metrics.updateElectionFromEligibleLeaderReplicasCount(2);
            assertEquals(2, ElectionFromEligibleLeaderReplicasPerSec.count());
        } finally {
            registry.shutdown();
        }
    }

    @Test
    public void testIgnoredStaticVoters() {
        MetricsRegistry registry = new MetricsRegistry();
        try (ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(registry))) {
            @SuppressWarnings("unchecked")
            Gauge<Integer> ignoredStaticVoters = (Gauge<Integer>) registry
                .allMetrics()
                .get(metricName("KafkaController", "IgnoredStaticVoters"));
            assertEquals(0, ignoredStaticVoters.value());
            metrics.setIgnoredStaticVoters(true);
            assertEquals(1, ignoredStaticVoters.value());
            metrics.setIgnoredStaticVoters(false);
            assertEquals(0, ignoredStaticVoters.value());
        } finally {
            registry.shutdown();
        }
    }

    private static final Uuid DRAIN_TOPIC_ID = Uuid.fromString("pEMSdUVWTXaFQUzLTznFSw");

    @SuppressWarnings("unchecked")
    private static int gaugeValue(MetricsRegistry registry, String name) {
        return ((Gauge<Integer>) registry.allMetrics().get(metricName("KafkaController", name))).value();
    }

    @Test
    public void testDrainingPartitionCountIsReportedByTheActiveControllerOnly() {
        MetricsRegistry registry = new MetricsRegistry();
        try (ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(registry))) {
            assertEquals(0, metrics.drainingPartitionCount());
            metrics.setDrainingPartitionCount(3);
            // A controller that is not active keeps the committed count but reports zero.
            assertEquals(0, metrics.drainingPartitionCount());
            assertEquals(0, gaugeValue(registry, "DrainingPartitionCount"));

            metrics.setActiveController(true);
            assertEquals(3, metrics.drainingPartitionCount());
            assertEquals(3, gaugeValue(registry, "DrainingPartitionCount"));
            metrics.addToDrainingPartitionCount(2);
            assertEquals(5, gaugeValue(registry, "DrainingPartitionCount"));
            metrics.addToDrainingPartitionCount(-5);
            assertEquals(0, gaugeValue(registry, "DrainingPartitionCount"));

            metrics.addToDrainingPartitionCount(4);
            metrics.setActiveController(false);
            assertEquals(0, gaugeValue(registry, "DrainingPartitionCount"));
            // Changes that are committed while the controller is a standby are there when it becomes active.
            metrics.addToDrainingPartitionCount(1);
            metrics.setActiveController(true);
            assertEquals(5, gaugeValue(registry, "DrainingPartitionCount"));
        } finally {
            registry.shutdown();
        }
    }

    @Test
    public void testPendingDrainRemovalsComparesDeadlinesWithTheClock() {
        MetricsRegistry registry = new MetricsRegistry();
        MockTime time = new MockTime(0, 1000L, 0L);
        try (ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(registry), time)) {
            metrics.setActiveController(true);
            assertEquals(0, metrics.pendingDrainRemovals());
            metrics.setDrainRemovalDeadline(DRAIN_TOPIC_ID, 2, 1500L);
            metrics.setDrainRemovalDeadline(DRAIN_TOPIC_ID, 1, 2000L);
            assertEquals(0, metrics.pendingDrainRemovals());

            // The value rises when a deadline passes, without any metadata change.
            time.sleep(499);
            assertEquals(0, gaugeValue(registry, "PendingDrainRemovals"));
            time.sleep(1);
            assertEquals(1, gaugeValue(registry, "PendingDrainRemovals"));
            time.sleep(499);
            assertEquals(1, metrics.pendingDrainRemovals());
            time.sleep(1);
            assertEquals(2, metrics.pendingDrainRemovals());
            assertEquals(2, gaugeValue(registry, "PendingDrainRemovals"));
        } finally {
            registry.shutdown();
        }
    }

    @Test
    public void testPendingDrainRemovalsIsZeroOnAControllerThatIsNotActive() {
        MockTime time = new MockTime(0, 1000L, 0L);
        try (ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.empty(), time)) {
            metrics.setDrainRemovalDeadline(DRAIN_TOPIC_ID, 2, 500L);
            assertEquals(0, metrics.pendingDrainRemovals());
            metrics.setActiveController(true);
            assertEquals(1, metrics.pendingDrainRemovals());
            metrics.setActiveController(false);
            assertEquals(0, metrics.pendingDrainRemovals());
        }
    }

    @Test
    public void testDrainRemovalDeadlineIsReplacedAndCleared() {
        MockTime time = new MockTime(0, 1000L, 0L);
        try (ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.empty(), time)) {
            metrics.setActiveController(true);
            metrics.setDrainRemovalDeadline(DRAIN_TOPIC_ID, 2, 500L);
            assertEquals(1, metrics.pendingDrainRemovals());
            // A later deadline for the same partition replaces the earlier one.
            metrics.setDrainRemovalDeadline(DRAIN_TOPIC_ID, 2, 5000L);
            assertEquals(0, metrics.pendingDrainRemovals());
            metrics.setDrainRemovalDeadline(DRAIN_TOPIC_ID, 2, 1000L);
            assertEquals(1, metrics.pendingDrainRemovals());

            metrics.clearDrainRemovalDeadline(DRAIN_TOPIC_ID, 2);
            assertEquals(0, metrics.pendingDrainRemovals());
            // Clearing a partition that has no deadline is harmless.
            metrics.clearDrainRemovalDeadline(DRAIN_TOPIC_ID, 2);
            metrics.clearDrainRemovalDeadline(Uuid.randomUuid(), 7);
            assertEquals(0, metrics.pendingDrainRemovals());
        }
    }

    @Test
    public void testSameIdInDifferentTopicsHasSeparateDeadlines() {
        MockTime time = new MockTime(0, 1000L, 0L);
        Uuid otherTopicId = Uuid.fromString("JKNp6fQaT-icHxh654ok-w");
        try (ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.empty(), time)) {
            metrics.setActiveController(true);
            metrics.setDrainRemovalDeadline(DRAIN_TOPIC_ID, 2, 500L);
            metrics.setDrainRemovalDeadline(otherTopicId, 2, 600L);
            assertEquals(2, metrics.pendingDrainRemovals());
            metrics.clearDrainRemovalDeadline(otherTopicId, 2);
            assertEquals(1, metrics.pendingDrainRemovals());
        }
    }

    @Test
    public void testSetDrainRemovalDeadlinesReplacesEveryDeadline() {
        MockTime time = new MockTime(0, 1000L, 0L);
        try (ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.empty(), time)) {
            metrics.setActiveController(true);
            metrics.setDrainRemovalDeadline(DRAIN_TOPIC_ID, 1, 100L);
            metrics.setDrainRemovalDeadline(DRAIN_TOPIC_ID, 2, 200L);
            assertEquals(2, metrics.pendingDrainRemovals());

            // As when a snapshot is loaded: partitions that it does not list are forgotten.
            metrics.setDrainRemovalDeadlines(Map.of(
                new TopicIdPartition(DRAIN_TOPIC_ID, 2), 9000L,
                new TopicIdPartition(DRAIN_TOPIC_ID, 3), 300L));
            assertEquals(1, metrics.pendingDrainRemovals());
            time.sleep(8000);
            assertEquals(2, metrics.pendingDrainRemovals());

            metrics.setDrainRemovalDeadlines(Map.of());
            assertEquals(0, metrics.pendingDrainRemovals());
        }
    }

    @Test
    public void testASaturatedDeadlineIsNeverPending() {
        MockTime time = new MockTime(0, Long.MAX_VALUE - 1, 0L);
        try (ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.empty(), time)) {
            metrics.setActiveController(true);
            metrics.setDrainRemovalDeadline(DRAIN_TOPIC_ID, 2, Long.MAX_VALUE);
            assertEquals(0, metrics.pendingDrainRemovals());
        }
    }

    @Test
    public void testDrainCompletedTotalCountsRemovalsOfTheActiveController() {
        MetricsRegistry registry = new MetricsRegistry();
        try (ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(registry))) {
            Meter drainCompleted = (Meter) registry.allMetrics().get(metricName("KafkaController", "DrainCompletedTotal"));
            assertEquals(0, drainCompleted.count());
            // Removals that are committed while this controller is a standby are not counted.
            metrics.updateDrainCompleted(3);
            assertEquals(0, drainCompleted.count());

            metrics.setActiveController(true);
            metrics.updateDrainCompleted(2);
            assertEquals(2, drainCompleted.count());
            metrics.updateDrainCompleted(0);
            metrics.updateDrainCompleted(-1);
            assertEquals(2, drainCompleted.count());
            metrics.updateDrainCompleted(1);
            assertEquals(3, drainCompleted.count());

            metrics.setActiveController(false);
            metrics.updateDrainCompleted(5);
            assertEquals(3, drainCompleted.count());
        } finally {
            registry.shutdown();
        }
    }

    @Test
    public void testDrainMetricsWorkWithoutARegistry() {
        try (ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.empty())) {
            metrics.setActiveController(true);
            metrics.setDrainingPartitionCount(2);
            metrics.updateDrainCompleted(2);
            metrics.setDrainRemovalDeadline(DRAIN_TOPIC_ID, 2, 0L);
            assertEquals(2, metrics.drainingPartitionCount());
            assertEquals(1, metrics.pendingDrainRemovals());
        }
    }
}
