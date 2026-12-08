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
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RemovePartitionRecord;
import org.apache.kafka.common.metadata.RemoveTopicRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.image.AclsImage;
import org.apache.kafka.image.ClientQuotasImage;
import org.apache.kafka.image.ClusterImage;
import org.apache.kafka.image.ConfigurationsImage;
import org.apache.kafka.image.DelegationTokenImage;
import org.apache.kafka.image.FeaturesImage;
import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.MetadataProvenance;
import org.apache.kafka.image.ProducerIdsImage;
import org.apache.kafka.image.ScramImage;
import org.apache.kafka.image.TopicsImage;
import org.apache.kafka.image.loader.LoaderManifest;
import org.apache.kafka.image.loader.LogDeltaManifest;
import org.apache.kafka.image.loader.SnapshotManifest;
import org.apache.kafka.image.writer.ImageReWriter;
import org.apache.kafka.image.writer.ImageWriterOptions;
import org.apache.kafka.metadata.PartitionDrain;
import org.apache.kafka.raft.LeaderAndEpoch;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.server.fault.MockFaultHandler;

import com.yammer.metrics.core.Gauge;
import com.yammer.metrics.core.Meter;
import com.yammer.metrics.core.MetricName;
import com.yammer.metrics.core.MetricsRegistry;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import static org.apache.kafka.controller.metrics.ControllerMetricsTestUtils.FakePartitionRegistrationType.NON_PREFERRED_LEADER;
import static org.apache.kafka.controller.metrics.ControllerMetricsTestUtils.FakePartitionRegistrationType.NORMAL;
import static org.apache.kafka.controller.metrics.ControllerMetricsTestUtils.FakePartitionRegistrationType.OFFLINE;
import static org.apache.kafka.controller.metrics.ControllerMetricsTestUtils.fakePartitionRegistration;
import static org.apache.kafka.controller.metrics.ControllerMetricsTestUtils.fakeTopicImage;
import static org.apache.kafka.controller.metrics.ControllerMetricsTestUtils.fakeTopicsImage;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public class ControllerMetadataMetricsPublisherTest {
    private static final long NOW = 10_000L;

    static class TestEnv implements AutoCloseable {
        MockFaultHandler faultHandler =
                new MockFaultHandler("ControllerMetadataMetricsPublisher");
        MetricsRegistry registry = new MetricsRegistry();
        MockTime time = new MockTime(0, NOW, 0L);
        ControllerMetadataMetrics metrics =
                new ControllerMetadataMetrics(Optional.of(registry), time);
        ControllerMetadataMetricsPublisher publisher;

        TestEnv() {
            this(0);
        }

        TestEnv(int nodeId) {
            publisher = new ControllerMetadataMetricsPublisher(nodeId, metrics, faultHandler);
            publisher.onControllerChange(new LeaderAndEpoch(OptionalInt.of(nodeId), 1));
        }

        @Override
        public void close() {
            try {
                publisher.close();
                faultHandler.maybeRethrowFirstException();
            } finally {
                registry.shutdown();
            }
        }
    }

    @Test
    public void testMetricsBeforePublishing() {
        try (TestEnv env = new TestEnv()) {
            assertEquals(0, env.metrics.activeBrokerCount());
            assertEquals(0, env.metrics.globalTopicCount());
            assertEquals(0, env.metrics.globalPartitionCount());
            assertEquals(0, env.metrics.offlinePartitionCount());
            assertEquals(0, env.metrics.preferredReplicaImbalanceCount());
            assertEquals(0, env.metrics.metadataErrorCount());
        }
    }

    static MetadataImage fakeImageFromTopicsImage(TopicsImage topicsImage) {
        return new MetadataImage(
            MetadataProvenance.EMPTY,
            FeaturesImage.EMPTY,
            ClusterImage.EMPTY,
            topicsImage,
            ConfigurationsImage.EMPTY,
            ClientQuotasImage.EMPTY,
            ProducerIdsImage.EMPTY,
            AclsImage.EMPTY,
            ScramImage.EMPTY,
            DelegationTokenImage.EMPTY);
    }

    static final TopicsImage TOPICS_IMAGE1;

    static final MetadataImage IMAGE1;

    static {
        TOPICS_IMAGE1 = fakeTopicsImage(
            fakeTopicImage("foo",
                Uuid.fromString("JKNp6fQaT-icHxh654ok-w"),
                    fakePartitionRegistration(NORMAL)),
            fakeTopicImage("bar",
                Uuid.fromString("pEMSdUVWTXaFQUzLTznFSw"),
                    fakePartitionRegistration(NORMAL),
                    fakePartitionRegistration(NORMAL),
                    fakePartitionRegistration(NON_PREFERRED_LEADER)),
            fakeTopicImage("quux",
                    Uuid.fromString("zkUT4lyyRke6VIaTw6RQWg"),
                    fakePartitionRegistration(OFFLINE),
                    fakePartitionRegistration(OFFLINE),
                    fakePartitionRegistration(OFFLINE))
        );
        IMAGE1 = fakeImageFromTopicsImage(TOPICS_IMAGE1);
    }

    @Test
    public void testPublish() {
        try (TestEnv env = new TestEnv()) {
            assertEquals(0, env.metrics.activeBrokerCount());
            assertEquals(0, env.metrics.globalTopicCount());
            assertEquals(0, env.metrics.globalPartitionCount());
            assertEquals(0, env.metrics.offlinePartitionCount());
            assertEquals(0, env.metrics.preferredReplicaImbalanceCount());
            assertEquals(0, env.metrics.metadataErrorCount());
        }
    }

    static LoaderManifest fakeManifest(boolean isSnapshot) {
        if (isSnapshot) {
            return new SnapshotManifest(MetadataProvenance.EMPTY, 0);
        } else {
            return LogDeltaManifest.newBuilder()
                .provenance(MetadataProvenance.EMPTY)
                .leaderAndEpoch(LeaderAndEpoch.UNKNOWN)
                .numBatches(0)
                .elapsedNs(0)
                .numBytes(0).build();
        }
    }

    @Test
    public void testLoadSnapshot() {
        try (TestEnv env = new TestEnv()) {
            MetadataDelta delta = new MetadataDelta.Builder()
                .setImage(MetadataImage.EMPTY)
                .build();
            ImageReWriter writer = new ImageReWriter(delta);
            IMAGE1.write(writer, new ImageWriterOptions.Builder(MetadataVersion.MINIMUM_VERSION).build());
            env.publisher.onMetadataUpdate(delta, IMAGE1, fakeManifest(true));
            assertEquals(0, env.metrics.activeBrokerCount());
            assertEquals(3, env.metrics.globalTopicCount());
            assertEquals(7, env.metrics.globalPartitionCount());
            assertEquals(3, env.metrics.offlinePartitionCount());
            assertEquals(4, env.metrics.preferredReplicaImbalanceCount());
            assertEquals(0, env.metrics.metadataErrorCount());
        }
    }

    // ---- partition drains

    private static final Uuid BAR_ID = TOPICS_IMAGE1.getTopic("bar").id();
    private static final Uuid FOO_ID = TOPICS_IMAGE1.getTopic("foo").id();

    /**
     * A drain record of a partition of topic bar in its write grace period.
     */
    private static PartitionDrainingRecord graceRecord(int partitionId, long writeFenceMs, long deadlineMs) {
        return new PartitionDrain(deadlineMs, writeFenceMs, false, PartitionDrain.NO_CONFIRMATION, false,
            PartitionDrain.NO_FINAL_OFFSET).toRecord(BAR_ID, partitionId);
    }

    /**
     * A drain record of a partition of topic bar whose writes are fenced.
     */
    private static PartitionDrainingRecord fencedRecord(int partitionId, long deadlineMs) {
        return fencedDrain(deadlineMs).toRecord(BAR_ID, partitionId);
    }

    private static PartitionDrain fencedDrain(long deadlineMs) {
        return new PartitionDrain(deadlineMs, 0L, true, PartitionDrain.NO_CONFIRMATION, false, PartitionDrain.NO_FINAL_OFFSET);
    }

    private static PartitionDrainingRecord cancelRecord(int partitionId) {
        return PartitionDrain.cancellation(BAR_ID, partitionId);
    }

    private static RemovePartitionRecord removeRecord(int partitionId) {
        return new RemovePartitionRecord().setTopicId(BAR_ID).setPartitionId(partitionId).setFinalOffset(0L);
    }

    /**
     * IMAGE1 with the given partitions of topic bar draining, fenced, and past their deadline.
     */
    private static MetadataImage drainingImage(int... partitionIds) {
        MetadataDelta delta = new MetadataDelta.Builder().setImage(IMAGE1).build();
        for (int partitionId : partitionIds) {
            delta.replay(fencedRecord(partitionId, NOW - 1));
        }
        return delta.apply(MetadataProvenance.EMPTY);
    }

    private static void publishSnapshot(TestEnv env, MetadataImage image) {
        env.publisher.onMetadataUpdate(new MetadataDelta.Builder().setImage(MetadataImage.EMPTY).build(),
                image, fakeManifest(true));
    }

    private static MetadataImage publishLog(TestEnv env, MetadataImage image, ApiMessage... records) {
        MetadataDelta delta = new MetadataDelta.Builder().setImage(image).build();
        for (ApiMessage record : records) {
            delta.replay(record);
        }
        MetadataImage newImage = delta.apply(MetadataProvenance.EMPTY);
        env.publisher.onMetadataUpdate(delta, newImage, fakeManifest(false));
        return newImage;
    }

    private static MetricName drainMetricName(String name) {
        return new MetricName("kafka.controller", "KafkaController", name, null,
                "kafka.controller:type=KafkaController,name=" + name);
    }

    private static long completedDrains(TestEnv env) {
        Meter meter = (Meter) env.registry.allMetrics().get(drainMetricName("DrainCompletedTotal"));
        assertNotNull(meter, "DrainCompletedTotal must be registered");
        return meter.count();
    }

    @SuppressWarnings("unchecked")
    private static int gauge(TestEnv env, String name) {
        Gauge<Integer> gauge = (Gauge<Integer>) env.registry.allMetrics().get(drainMetricName(name));
        assertNotNull(gauge, name + " must be registered");
        return gauge.value();
    }

    /**
     * Check both drain gauges, through the metrics object and through the registry.
     */
    private static void assertDrainGauges(TestEnv env, int expectedDraining, int expectedPending) {
        assertEquals(expectedDraining, env.metrics.drainingPartitionCount(), "DrainingPartitionCount");
        assertEquals(expectedDraining, gauge(env, "DrainingPartitionCount"), "DrainingPartitionCount");
        assertEquals(expectedPending, env.metrics.pendingDrainRemovals(), "PendingDrainRemovals");
        assertEquals(expectedPending, gauge(env, "PendingDrainRemovals"), "PendingDrainRemovals");
    }

    @Test
    public void testDrainingMetricsAfterSnapshotResumeAndRemoval() {
        try (TestEnv env = new TestEnv()) {
            MetadataDelta draining = new MetadataDelta.Builder().setImage(IMAGE1).build();
            draining.replay(graceRecord(2, NOW + 100, NOW + 200));
            MetadataImage drainingImage = draining.apply(MetadataProvenance.EMPTY);
            env.publisher.onMetadataUpdate(draining, drainingImage, fakeManifest(true));
            assertDrainGauges(env, 1, 0);

            MetadataImage resumedImage = publishLog(env, drainingImage, cancelRecord(2));
            assertDrainGauges(env, 0, 0);
            assertEquals(7, env.metrics.globalPartitionCount());

            publishLog(env, resumedImage, fencedRecord(2, NOW - 1), removeRecord(2));
            assertDrainGauges(env, 0, 0);
            assertEquals(6, env.metrics.globalPartitionCount());
        }
    }

    @Test
    public void testDrainGaugesWaitForKnownLocalLeadership() {
        try (TestEnv env = new TestEnv()) {
            env.publisher.onControllerChange(LeaderAndEpoch.UNKNOWN);
            publishSnapshot(env, drainingImage(2));
            assertDrainGauges(env, 0, 0);
            assertEquals(7, env.metrics.globalPartitionCount());
            env.publisher.onControllerChange(new LeaderAndEpoch(OptionalInt.of(0), 2));
            assertDrainGauges(env, 1, 1);
            env.publisher.onControllerChange(new LeaderAndEpoch(OptionalInt.empty(), 3));
            assertDrainGauges(env, 0, 0);
        }
    }

    @Test
    public void testDrainGaugesUseConfiguredNonzeroControllerId() {
        try (TestEnv env = new TestEnv(42)) {
            env.publisher.onControllerChange(new LeaderAndEpoch(OptionalInt.of(0), 2));
            publishSnapshot(env, drainingImage(1, 2));
            assertDrainGauges(env, 0, 0);
            env.publisher.onControllerChange(new LeaderAndEpoch(OptionalInt.of(42), 3));
            assertDrainGauges(env, 2, 2);
            env.publisher.onControllerChange(new LeaderAndEpoch(OptionalInt.empty(), 4));
            assertDrainGauges(env, 0, 0);
        }
    }

    @Test
    public void testStandbyDrainGaugesRetainMetadataAcrossLeadershipChanges() {
        try (TestEnv env = new TestEnv()) {
            env.publisher.onControllerChange(new LeaderAndEpoch(OptionalInt.of(1), 2));
            publishSnapshot(env, IMAGE1);
            MetadataImage image = publishLog(env, IMAGE1, fencedRecord(2, NOW - 1));
            assertDrainGauges(env, 0, 0);
            assertEquals(7, env.metrics.globalPartitionCount());
            // The controller that becomes active reports the committed state at once.
            env.publisher.onControllerChange(new LeaderAndEpoch(OptionalInt.of(0), 3));
            assertDrainGauges(env, 1, 1);
            env.publisher.onControllerChange(new LeaderAndEpoch(OptionalInt.of(0), 4));
            assertDrainGauges(env, 1, 1);
            env.publisher.onControllerChange(new LeaderAndEpoch(OptionalInt.of(1), 5));
            image = publishLog(env, image, graceRecord(1, NOW + 100, NOW + 200));
            assertDrainGauges(env, 0, 0);
            env.publisher.onControllerChange(new LeaderAndEpoch(OptionalInt.of(0), 6));
            assertDrainGauges(env, 2, 1);
            assertEquals(7, env.metrics.globalPartitionCount());
        }
    }

    @Test
    public void testCancelAndRemoveDrainsHaveDifferentCompletionEffects() {
        try (TestEnv env = new TestEnv()) {
            MetadataImage image = drainingImage(1, 2);
            publishSnapshot(env, image);
            assertDrainGauges(env, 2, 2);
            assertEquals(0L, completedDrains(env));
            image = publishLog(env, image, cancelRecord(2));
            assertDrainGauges(env, 1, 1);
            assertEquals(0L, completedDrains(env));
            assertEquals(7, env.metrics.globalPartitionCount());
            publishLog(env, image, removeRecord(1));
            assertDrainGauges(env, 0, 0);
            assertEquals(1L, completedDrains(env));
            assertEquals(6, env.metrics.globalPartitionCount());
        }
    }

    @Test
    public void testCoalescedDrainAndRemoveRecordsCountEachCompletion() {
        try (TestEnv env = new TestEnv()) {
            publishSnapshot(env, IMAGE1);
            MetadataImage image = publishLog(env, IMAGE1, fencedRecord(2, NOW - 1), removeRecord(2));
            assertDrainGauges(env, 0, 0);
            assertEquals(1L, completedDrains(env));
            image = publishLog(env, image, fencedRecord(1, NOW - 1), cancelRecord(1));
            assertDrainGauges(env, 0, 0);
            assertEquals(1L, completedDrains(env));
            publishLog(env, image, fencedRecord(1, NOW - 1), removeRecord(1),
                    fencedRecord(0, NOW - 1), removeRecord(0));
            assertDrainGauges(env, 0, 0);
            assertEquals(3L, completedDrains(env));
            assertEquals(4, env.metrics.globalPartitionCount());
        }
    }

    @Test
    public void testRepeatedRemovalOfMissingPartitionDoesNotCountAgain() {
        try (TestEnv env = new TestEnv()) {
            MetadataImage image = drainingImage(2);
            publishSnapshot(env, image);
            image = publishLog(env, image, removeRecord(2), removeRecord(2), removeRecord(99));
            assertDrainGauges(env, 0, 0);
            assertEquals(1L, completedDrains(env));
            assertEquals(6, env.metrics.globalPartitionCount());
            publishLog(env, image, removeRecord(2));
            assertEquals(1L, completedDrains(env));
            assertEquals(6, env.metrics.globalPartitionCount());
        }
    }

    @Test
    public void testWholeTopicDeletionClearsPendingWithoutCompletingIndividualDrains() {
        try (TestEnv env = new TestEnv()) {
            MetadataImage image = drainingImage(1, 2);
            publishSnapshot(env, image);
            assertDrainGauges(env, 2, 2);
            publishLog(env, image, new RemoveTopicRecord().setTopicId(BAR_ID));
            assertDrainGauges(env, 0, 0);
            assertEquals(0L, completedDrains(env));
            assertEquals(2, env.metrics.globalTopicCount());
            assertEquals(4, env.metrics.globalPartitionCount());
        }
    }

    @Test
    public void testCompletionSurvivesCoalescedWholeTopicDeletion() {
        try (TestEnv env = new TestEnv()) {
            MetadataImage image = drainingImage(2);
            publishSnapshot(env, image);
            publishLog(env, image, removeRecord(2), new RemoveTopicRecord().setTopicId(BAR_ID));
            assertDrainGauges(env, 0, 0);
            assertEquals(1L, completedDrains(env));
            assertEquals(4, env.metrics.globalPartitionCount());
        }
    }

    @Test
    public void testSnapshotsInitializeGaugesWithoutCompletingOrResettingDrains() {
        MetadataImage removedImage;
        try (TestEnv env = new TestEnv()) {
            MetadataImage image = drainingImage(2);
            publishSnapshot(env, image);
            assertDrainGauges(env, 1, 1);
            publishSnapshot(env, IMAGE1);
            assertDrainGauges(env, 0, 0);
            assertEquals(0L, completedDrains(env));
            publishSnapshot(env, image);
            assertDrainGauges(env, 1, 1);
            removedImage = publishLog(env, image, removeRecord(2));
            assertEquals(1L, completedDrains(env));
            publishSnapshot(env, removedImage);
            assertDrainGauges(env, 0, 0);
            assertEquals(1L, completedDrains(env));
        }
        try (TestEnv restarted = new TestEnv()) {
            publishSnapshot(restarted, removedImage);
            assertDrainGauges(restarted, 0, 0);
            assertEquals(0L, completedDrains(restarted));
        }
    }

    @Test
    public void testStandbyCompletionsAreNotBackfilledOnActivation() {
        try (TestEnv env = new TestEnv()) {
            env.publisher.onControllerChange(new LeaderAndEpoch(OptionalInt.of(1), 2));
            MetadataImage image = drainingImage(2);
            publishSnapshot(env, image);
            image = publishLog(env, image, removeRecord(2));
            assertDrainGauges(env, 0, 0);
            assertEquals(0L, completedDrains(env));
            env.publisher.onControllerChange(new LeaderAndEpoch(OptionalInt.of(0), 3));
            assertDrainGauges(env, 0, 0);
            assertEquals(0L, completedDrains(env));
            image = publishLog(env, image, fencedRecord(1, NOW - 1), removeRecord(1));
            assertEquals(1L, completedDrains(env));
            env.publisher.onControllerChange(new LeaderAndEpoch(OptionalInt.of(1), 4));
            publishLog(env, image, fencedRecord(0, NOW - 1), removeRecord(0));
            assertEquals(1L, completedDrains(env));
            env.publisher.onControllerChange(new LeaderAndEpoch(OptionalInt.of(0), 5));
            assertDrainGauges(env, 0, 0);
            assertEquals(1L, completedDrains(env));
        }
    }

    @Test
    public void testPendingDrainRemovalsCountsOnlyFencedDrainsAtOrPastTheirDeadline() {
        try (TestEnv env = new TestEnv()) {
            publishSnapshot(env, IMAGE1);
            // Partition 2: in its grace period, with a planned deadline that has already passed.
            // Partition 1: fenced, deadline in the future. Partition 0: fenced, deadline now.
            publishLog(env, IMAGE1,
                graceRecord(2, NOW - 200, NOW - 100),
                fencedRecord(1, NOW + 1),
                fencedRecord(0, NOW));
            assertDrainGauges(env, 3, 1);
        }
    }

    @Test
    public void testPendingDrainRemovalsRisesWithTheClockWithoutAMetadataChange() {
        try (TestEnv env = new TestEnv()) {
            publishSnapshot(env, IMAGE1);
            publishLog(env, IMAGE1, fencedRecord(2, NOW + 1000), fencedRecord(1, NOW + 2000));
            assertDrainGauges(env, 2, 0);
            env.time.sleep(999);
            assertDrainGauges(env, 2, 0);
            env.time.sleep(1);
            assertDrainGauges(env, 2, 1);
            env.time.sleep(1000);
            assertDrainGauges(env, 2, 2);
        }
    }

    @Test
    public void testPendingDrainRemovalsThroughEveryStepOfADrain() {
        try (TestEnv env = new TestEnv()) {
            publishSnapshot(env, IMAGE1);
            MetadataImage image = publishLog(env, IMAGE1, graceRecord(2, NOW + 100, NOW + 200));
            assertDrainGauges(env, 1, 0);
            env.time.sleep(100);
            image = publishLog(env, image, fencedRecord(2, NOW + 200));
            assertDrainGauges(env, 1, 0);
            // The leader confirms before the deadline: still not pending.
            image = publishLog(env, image, fencedDrain(NOW + 200).confirmed(200).toRecord(BAR_ID, 2));
            assertDrainGauges(env, 1, 0);
            env.time.sleep(100);
            assertDrainGauges(env, 1, 1);
            image = publishLog(env, image, fencedDrain(NOW + 200).confirmed(200).seal().toRecord(BAR_ID, 2));
            assertDrainGauges(env, 1, 1);
            image = publishLog(env, image,
                fencedDrain(NOW + 200).confirmed(200).seal().withFinalOffset(55L).toRecord(BAR_ID, 2));
            assertDrainGauges(env, 1, 1);
            assertEquals(0L, completedDrains(env));
            publishLog(env, image, removeRecord(2).setFinalOffset(55L));
            assertDrainGauges(env, 0, 0);
            assertEquals(1L, completedDrains(env));
        }
    }

    @Test
    public void testLateFenceRecordMovesThePendingDeadline() {
        try (TestEnv env = new TestEnv()) {
            publishSnapshot(env, IMAGE1);
            MetadataImage image = publishLog(env, IMAGE1, graceRecord(2, NOW + 100, NOW + 200));
            // The controller records the fence 50 ms late, which moves the deadline by 50 ms.
            env.time.sleep(150);
            publishLog(env, image, new PartitionDrain(NOW + 250, NOW + 150, true, PartitionDrain.NO_CONFIRMATION, false,
                PartitionDrain.NO_FINAL_OFFSET).toRecord(BAR_ID, 2));
            env.time.sleep(50);
            assertDrainGauges(env, 1, 0);
            env.time.sleep(49);
            assertDrainGauges(env, 1, 0);
            env.time.sleep(1);
            assertDrainGauges(env, 1, 1);
        }
    }

    @Test
    public void testSnapshotRebuildsThePendingRemovalDeadlines() {
        try (TestEnv env = new TestEnv()) {
            MetadataDelta delta = new MetadataDelta.Builder().setImage(IMAGE1).build();
            delta.replay(graceRecord(2, NOW - 200, NOW - 100));
            delta.replay(fencedRecord(1, NOW - 1));
            delta.replay(fencedRecord(0, NOW + 500));
            delta.replay(fencedDrain(NOW - 1).toRecord(FOO_ID, 0));
            MetadataImage image = delta.apply(MetadataProvenance.EMPTY);
            publishSnapshot(env, image);
            assertDrainGauges(env, 4, 2);
            env.time.sleep(500);
            assertDrainGauges(env, 4, 3);

            // A later snapshot in which the drains are gone leaves no deadline behind.
            publishSnapshot(env, IMAGE1);
            assertDrainGauges(env, 0, 0);
        }
    }

    @Test
    public void testSnapshotReplacesDeadlinesKnownFromTheLog() {
        try (TestEnv env = new TestEnv()) {
            publishSnapshot(env, IMAGE1);
            MetadataImage image = publishLog(env, IMAGE1, fencedRecord(2, NOW - 1), fencedRecord(1, NOW - 1));
            assertDrainGauges(env, 2, 2);
            // The snapshot was taken after partition 2 was removed and the drain of partition 1 was cancelled.
            MetadataDelta delta = new MetadataDelta.Builder().setImage(image).build();
            delta.replay(removeRecord(2));
            delta.replay(cancelRecord(1));
            publishSnapshot(env, delta.apply(MetadataProvenance.EMPTY));
            assertDrainGauges(env, 0, 0);
            // A snapshot is not a removal that this controller committed.
            assertEquals(0L, completedDrains(env));
            assertEquals(6, env.metrics.globalPartitionCount());
        }
    }

    @Test
    public void testDrainsOfDifferentTopicsAreCountedTogether() {
        try (TestEnv env = new TestEnv()) {
            publishSnapshot(env, IMAGE1);
            MetadataImage image = publishLog(env, IMAGE1,
                fencedRecord(2, NOW - 1),
                fencedDrain(NOW - 1).toRecord(FOO_ID, 0));
            assertDrainGauges(env, 2, 2);
            // Deleting one topic leaves the drain of the other one alone.
            publishLog(env, image, new RemoveTopicRecord().setTopicId(FOO_ID));
            assertDrainGauges(env, 1, 1);
            assertEquals(0L, completedDrains(env));
        }
    }

    @Test
    public void testRecreatedPartitionIsNotPending() {
        try (TestEnv env = new TestEnv()) {
            MetadataImage image = drainingImage(2);
            publishSnapshot(env, image);
            assertDrainGauges(env, 1, 1);
            // The removal and the recreation of the ID arrive in one delta.
            image = publishLog(env, image, removeRecord(2), new PartitionRecord().setTopicId(BAR_ID).setPartitionId(2).
                setReplicas(List.of(0, 1, 2)).setIsr(List.of(0, 1, 2)).setLeader(0).
                setLeaderEpoch(101).setStartLeaderEpoch(101).setStartOffset(9L));
            assertDrainGauges(env, 0, 0);
            assertEquals(1L, completedDrains(env));
            assertEquals(7, env.metrics.globalPartitionCount());

            // The recreated partition drains like any other.
            publishLog(env, image, fencedRecord(2, NOW + 100));
            assertDrainGauges(env, 1, 0);
        }
    }

    @Test
    public void testPartitionChangeOfADrainingPartitionKeepsTheGauges() {
        try (TestEnv env = new TestEnv()) {
            MetadataImage image = drainingImage(2);
            publishSnapshot(env, image);
            publishLog(env, image, new PartitionChangeRecord().setTopicId(BAR_ID).setPartitionId(2).setLeader(0));
            assertDrainGauges(env, 1, 1);
            assertEquals(7, env.metrics.globalPartitionCount());
        }
    }

    @Test
    public void testTopicCreatedAndDrainedInOneDelta() {
        try (TestEnv env = new TestEnv()) {
            publishSnapshot(env, IMAGE1);
            Uuid newId = Uuid.fromString("Xx3rE6PoRxWUW7ZVjCdxQQ");
            publishLog(env, IMAGE1,
                new TopicRecord().setName("new").setTopicId(newId),
                new PartitionRecord().setTopicId(newId).setPartitionId(0).
                    setReplicas(List.of(0)).setIsr(List.of(0)).setLeader(0),
                new PartitionRecord().setTopicId(newId).setPartitionId(1).
                    setReplicas(List.of(0)).setIsr(List.of(0)).setLeader(0),
                fencedDrain(NOW - 1).toRecord(newId, 1));
            assertDrainGauges(env, 1, 1);
            assertEquals(4, env.metrics.globalTopicCount());
            assertEquals(9, env.metrics.globalPartitionCount());
        }
    }
}
