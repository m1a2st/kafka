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
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.image.TopicDelta;
import org.apache.kafka.image.TopicImage;
import org.apache.kafka.image.writer.ImageWriterOptions;
import org.apache.kafka.metadata.BrokerRegistration;
import org.apache.kafka.metadata.LeaderRecoveryState;
import org.apache.kafka.metadata.PartitionDrain;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.server.common.MetadataVersion;

import com.yammer.metrics.core.MetricsRegistry;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.kafka.controller.metrics.ControllerMetricsTestUtils.FakePartitionRegistrationType.NON_PREFERRED_LEADER;
import static org.apache.kafka.controller.metrics.ControllerMetricsTestUtils.FakePartitionRegistrationType.NORMAL;
import static org.apache.kafka.controller.metrics.ControllerMetricsTestUtils.FakePartitionRegistrationType.OFFLINE;
import static org.apache.kafka.controller.metrics.ControllerMetricsTestUtils.fakePartitionRegistration;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class ControllerMetricsChangesTest {
    @Test
    public void testDelta() {
        assertEquals(0, ControllerMetricsChanges.delta(false, false));
        assertEquals(1, ControllerMetricsChanges.delta(false, true));
        assertEquals(-1, ControllerMetricsChanges.delta(true, false));
        assertEquals(0, ControllerMetricsChanges.delta(true, true));
    }

    private static BrokerRegistration brokerRegistration(
        int brokerId,
        boolean fenced
    ) {
        return brokerRegistration(brokerId, fenced, false);
    }

    private static BrokerRegistration brokerRegistration(
        int brokerId,
        boolean fenced,
        boolean controlledShutdown
    ) {
        return new BrokerRegistration.Builder().
            setId(brokerId).
            setEpoch(100L).
            setIncarnationId(Uuid.fromString("Pxi6QwS2RFuN8VSKjqJZyQ")).
            setFenced(fenced).
            setInControlledShutdown(controlledShutdown).
            build();
    }

    @Test
    public void testInitialValues() {
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        assertEquals(0, changes.fencedBrokersChange());
        assertEquals(0, changes.activeBrokersChange());
        assertEquals(0, changes.globalTopicsChange());
        assertEquals(0, changes.globalPartitionsChange());
        assertEquals(0, changes.offlinePartitionsChange());
        assertEquals(0, changes.partitionsWithoutPreferredLeaderChange());
    }

    @Test
    public void testHandleNewUnfencedBroker() {
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(new MetricsRegistry()));
        int brokerId = 1;
        changes.handleBrokerChange(null, brokerRegistration(brokerId, false), metrics);
        assertEquals(0, changes.fencedBrokersChange());
        assertEquals(1, changes.activeBrokersChange());
        assertEquals(BrokerRegistrationState.ACTIVE.state(), metrics.brokerRegistrationState(brokerId));
    }

    @Test
    public void testHandleNewFencedBroker() {
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(new MetricsRegistry()));
        int brokerId = 1;
        changes.handleBrokerChange(null, brokerRegistration(brokerId, true), metrics);
        assertEquals(1, changes.fencedBrokersChange());
        assertEquals(0, changes.activeBrokersChange());
        assertEquals(BrokerRegistrationState.FENCED.state(), metrics.brokerRegistrationState(brokerId));
    }

    @Test
    public void testHandleBrokerFencing() {
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(new MetricsRegistry()));
        int brokerId = 1;
        changes.handleBrokerChange(brokerRegistration(brokerId, false), brokerRegistration(brokerId, true), metrics);
        assertEquals(1, changes.fencedBrokersChange());
        assertEquals(-1, changes.activeBrokersChange());
        assertEquals(BrokerRegistrationState.FENCED.state(), metrics.brokerRegistrationState(brokerId));
    }

    @Test
    public void testHandleBrokerInControlledShutdownFencing() {
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(new MetricsRegistry()));
        int brokerId = 1;
        changes.handleBrokerChange(brokerRegistration(brokerId, false, true), brokerRegistration(brokerId, true, true), metrics);
        assertEquals(1, changes.fencedBrokersChange());
        assertEquals(-1, changes.activeBrokersChange());
        assertEquals(BrokerRegistrationState.FENCED.state(), metrics.brokerRegistrationState(brokerId));
    }

    @Test
    public void testHandleBrokerUnfencing() {
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(new MetricsRegistry()));
        int brokerId = 1;
        changes.handleBrokerChange(brokerRegistration(brokerId, true), brokerRegistration(brokerId, false), metrics);
        assertEquals(-1, changes.fencedBrokersChange());
        assertEquals(1, changes.activeBrokersChange());
        assertEquals(BrokerRegistrationState.ACTIVE.state(), metrics.brokerRegistrationState(brokerId));
    }

    @Test
    public void testHandleBrokerControlledShutdown() {
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(new MetricsRegistry()));
        int brokerId = 1;
        changes.handleBrokerChange(brokerRegistration(brokerId, false), brokerRegistration(brokerId, false, true), metrics);
        assertEquals(0, changes.fencedBrokersChange());
        assertEquals(0, changes.activeBrokersChange());
        assertEquals(1, changes.controlledShutdownBrokersChange());
        assertEquals(BrokerRegistrationState.CONTROLLED_SHUTDOWN.state(), metrics.brokerRegistrationState(brokerId));
    }

    @Test
    public void testHandleUnregisterBroker() {
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.of(new MetricsRegistry()));
        int brokerId = 1;
        changes.handleBrokerChange(brokerRegistration(brokerId, true, true), null, metrics);
        assertEquals(-1, changes.fencedBrokersChange());
        assertEquals(0, changes.activeBrokersChange());
        assertEquals(-1, changes.controlledShutdownBrokersChange());
        assertEquals(BrokerRegistrationState.UNREGISTERED.state(), metrics.brokerRegistrationState(brokerId));
    }

    @Test
    public void testHandleDeletedTopic() {
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        Map<Integer, PartitionRegistration> partitions = new HashMap<>();
        partitions.put(0, fakePartitionRegistration(NORMAL));
        partitions.put(1, fakePartitionRegistration(NORMAL));
        partitions.put(2, fakePartitionRegistration(NON_PREFERRED_LEADER));
        partitions.put(3, fakePartitionRegistration(NON_PREFERRED_LEADER));
        partitions.put(4, fakePartitionRegistration(OFFLINE));
        TopicImage topicImage = new TopicImage("foo",
                Uuid.fromString("wXtW6pQbTS2CL6PjdRCqVw"),
                partitions);
        changes.handleDeletedTopic(topicImage);
        assertEquals(-1, changes.globalTopicsChange());
        assertEquals(-5, changes.globalPartitionsChange());
        assertEquals(-1, changes.offlinePartitionsChange());
        // The offline partition counts as a partition without its preferred leader.
        assertEquals(-3, changes.partitionsWithoutPreferredLeaderChange());
    }

    static final Uuid FOO_ID = Uuid.fromString("wXtW6pQbTS2CL6PjdRCqVw");

    static final TopicDelta TOPIC_DELTA1;

    static final TopicDelta TOPIC_DELTA2;

    static {
        ImageWriterOptions options = new ImageWriterOptions.Builder(MetadataVersion.IBP_3_7_IV0).build(); // highest MV for PartitionRecord v0
        TOPIC_DELTA1 = new TopicDelta(new TopicImage("foo", FOO_ID, Map.of()));
        TOPIC_DELTA1.replay((PartitionRecord) fakePartitionRegistration(NORMAL).
                toRecord(FOO_ID, 0, options).message());
        TOPIC_DELTA1.replay((PartitionRecord) fakePartitionRegistration(NORMAL).
                toRecord(FOO_ID, 1, options).message());
        TOPIC_DELTA1.replay((PartitionRecord) fakePartitionRegistration(NORMAL).
                toRecord(FOO_ID, 2, options).message());
        TOPIC_DELTA1.replay((PartitionRecord) fakePartitionRegistration(NON_PREFERRED_LEADER).
                toRecord(FOO_ID, 3, options).message());
        TOPIC_DELTA1.replay((PartitionRecord) fakePartitionRegistration(NON_PREFERRED_LEADER).
                toRecord(FOO_ID, 4, options).message());

        TOPIC_DELTA2 = new TopicDelta(TOPIC_DELTA1.apply());
        TOPIC_DELTA2.replay(new PartitionChangeRecord().
                setPartitionId(1).
                setTopicId(FOO_ID).
                setLeader(1));
        TOPIC_DELTA2.replay((PartitionRecord) fakePartitionRegistration(NORMAL).
                toRecord(FOO_ID, 5, options).message());
    }

    @Test
    public void testHandleNewTopic() {
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        changes.handleTopicChange(null, TOPIC_DELTA1);
        assertEquals(1, changes.globalTopicsChange());
        assertEquals(5, changes.globalPartitionsChange());
        assertEquals(0, changes.offlinePartitionsChange());
        assertEquals(2, changes.partitionsWithoutPreferredLeaderChange());
    }

    @Test
    public void testTopicChange() {
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        changes.handleTopicChange(TOPIC_DELTA2.image(), TOPIC_DELTA2);
        assertEquals(0, changes.globalTopicsChange());
        assertEquals(1, changes.globalPartitionsChange());
        assertEquals(0, changes.offlinePartitionsChange());
        assertEquals(1, changes.partitionsWithoutPreferredLeaderChange());
    }

    @Test
    public void testTopicElectionResult() {
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        TopicImage image = new TopicImage("foo", FOO_ID, Map.of());
        TopicDelta delta = new TopicDelta(image);
        delta.replay(new PartitionRecord().setPartitionId(0).setLeader(0).setIsr(List.of(0, 1)).setReplicas(List.of(0, 1, 2)));
        delta.replay(new PartitionChangeRecord().setPartitionId(0).setLeader(2).setIsr(List.of(2)).setLeaderRecoveryState(LeaderRecoveryState.RECOVERING.value()));

        delta.replay(new PartitionRecord().setPartitionId(1).setLeader(-1).setIsr(List.of()).setEligibleLeaderReplicas(List.of(0, 1)).setReplicas(List.of(0, 1, 2)));
        delta.replay(new PartitionChangeRecord().setPartitionId(1).setLeader(1).setIsr(List.of(1)).setEligibleLeaderReplicas(List.of(0, 1)));
        changes.handleTopicChange(image, delta);
        assertEquals(1, changes.uncleanLeaderElection());
        assertEquals(1, changes.electionFromElr());
    }

    // ---- partition drains

    private static final long NOW = 10_000L;

    private static PartitionDrainingRecord drainRecord(int partitionId, PartitionDrain drain) {
        return drain.toRecord(FOO_ID, partitionId);
    }

    private static PartitionDrain inGrace(long writeFenceMs, long deadlineMs) {
        return new PartitionDrain(deadlineMs, writeFenceMs, false, PartitionDrain.NO_CONFIRMATION, false, PartitionDrain.NO_FINAL_OFFSET);
    }

    private static PartitionDrain fenced(long deadlineMs) {
        return new PartitionDrain(deadlineMs, 0L, true, PartitionDrain.NO_CONFIRMATION, false, PartitionDrain.NO_FINAL_OFFSET);
    }

    private static RemovePartitionRecord removeRecord(int partitionId) {
        return new RemovePartitionRecord().setTopicId(FOO_ID).setPartitionId(partitionId).setFinalOffset(0L);
    }

    /**
     * Metrics of an active controller whose clock stands at NOW.
     */
    private static ControllerMetadataMetrics activeMetrics() {
        ControllerMetadataMetrics metrics = new ControllerMetadataMetrics(Optional.empty(), new MockTime(0, NOW, 0L));
        metrics.setActiveController(true);
        return metrics;
    }

    /**
     * Apply the records as one delta on top of the image, publish the metric changes, and return the new image.
     */
    private static TopicImage change(ControllerMetadataMetrics metrics, TopicImage image, ApiMessage... records) {
        TopicDelta delta = new TopicDelta(image);
        for (ApiMessage record : records) {
            if (record instanceof PartitionDrainingRecord draining) {
                delta.replay(draining);
            } else if (record instanceof RemovePartitionRecord removal) {
                delta.replay(removal);
            } else if (record instanceof PartitionRecord partition) {
                delta.replay(partition);
            } else {
                delta.replay((PartitionChangeRecord) record);
            }
        }
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        changes.handleTopicChange(image, delta);
        changes.apply(metrics);
        return delta.apply();
    }

    @Test
    public void testRemovalUpdatesPartitionMetrics() {
        TopicImage image = TOPIC_DELTA1.apply();
        TopicDelta delta = new TopicDelta(image);
        delta.replay(removeRecord(4));
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        changes.handleTopicChange(image, delta);
        assertEquals(-1, changes.globalPartitionsChange());
        // Partition 4 was not led by its preferred replica.
        assertEquals(-1, changes.partitionsWithoutPreferredLeaderChange());
        assertEquals(0, changes.offlinePartitionsChange());
        assertEquals(0, changes.globalTopicsChange());
    }

    @Test
    public void testRemovalOfSeveralPartitionsInOneDelta() {
        TopicImage image = TOPIC_DELTA1.apply();
        TopicDelta delta = new TopicDelta(image);
        delta.replay(removeRecord(4));
        delta.replay(removeRecord(3));
        delta.replay(removeRecord(2));
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        changes.handleTopicChange(image, delta);
        assertEquals(-3, changes.globalPartitionsChange());
        assertEquals(-2, changes.partitionsWithoutPreferredLeaderChange());
    }

    @Test
    public void testRemovalOfAnOfflinePartitionUpdatesTheOfflineCount() {
        TopicDelta creation = new TopicDelta(new TopicImage("foo", FOO_ID, Map.of()));
        ImageWriterOptions options = new ImageWriterOptions.Builder(MetadataVersion.IBP_3_7_IV0).build();
        creation.replay((PartitionRecord) fakePartitionRegistration(NORMAL).toRecord(FOO_ID, 0, options).message());
        creation.replay((PartitionRecord) fakePartitionRegistration(OFFLINE).toRecord(FOO_ID, 1, options).message());
        TopicImage image = creation.apply();

        TopicDelta delta = new TopicDelta(image);
        delta.replay(removeRecord(1));
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        changes.handleTopicChange(image, delta);
        assertEquals(-1, changes.globalPartitionsChange());
        assertEquals(-1, changes.offlinePartitionsChange());
        assertEquals(-1, changes.partitionsWithoutPreferredLeaderChange());
    }

    @Test
    public void testRemovalOfAnIdThatTheTopicDoesNotHaveChangesNothing() {
        TopicImage image = TOPIC_DELTA1.apply();
        TopicDelta delta = new TopicDelta(image);
        delta.replay(removeRecord(17));
        ControllerMetricsChanges changes = new ControllerMetricsChanges();
        changes.handleTopicChange(image, delta);
        assertEquals(0, changes.globalPartitionsChange());
        assertEquals(0, changes.offlinePartitionsChange());
        assertEquals(0, changes.partitionsWithoutPreferredLeaderChange());
    }

    @Test
    public void testStartingADrainCountsTheDrainingPartitions() {
        try (ControllerMetadataMetrics metrics = activeMetrics()) {
            TopicImage image = change(metrics, TOPIC_DELTA1.apply(),
                drainRecord(3, inGrace(NOW + 100, NOW + 200)),
                drainRecord(4, inGrace(NOW + 100, NOW + 200)));
            assertEquals(2, metrics.drainingPartitionCount());
            assertEquals(0, metrics.pendingDrainRemovals());
            assertEquals(5, image.partitions().size());
        }
    }

    @Test
    public void testEveryFurtherDrainRecordOfAPartitionCountsItOnce() {
        try (ControllerMetadataMetrics metrics = activeMetrics()) {
            TopicImage image = change(metrics, TOPIC_DELTA1.apply(), drainRecord(4, inGrace(NOW + 100, NOW + 200)));
            image = change(metrics, image, drainRecord(4, fenced(NOW + 200)));
            image = change(metrics, image, drainRecord(4, fenced(NOW + 200).confirmed(200)));
            image = change(metrics, image, drainRecord(4, fenced(NOW + 200).confirmed(200).seal()));
            change(metrics, image, drainRecord(4, fenced(NOW + 200).confirmed(200).seal().withFinalOffset(5L)));
            assertEquals(1, metrics.drainingPartitionCount());
        }
    }

    @Test
    public void testDrainingMetricsTrackNetState() {
        try (ControllerMetadataMetrics metrics = activeMetrics()) {
            TopicImage draining = change(metrics, TOPIC_DELTA1.apply(), drainRecord(4, inGrace(NOW + 100, NOW + 200)));
            assertEquals(1, metrics.drainingPartitionCount());
            change(metrics, draining, PartitionDrain.cancellation(FOO_ID, 4));
            assertEquals(0, metrics.drainingPartitionCount());
        }
    }

    @Test
    public void testDrainStartedAndCancelledInOneDeltaLeavesNoTrace() {
        try (ControllerMetadataMetrics metrics = activeMetrics()) {
            change(metrics, TOPIC_DELTA1.apply(),
                drainRecord(4, fenced(NOW - 1)),
                PartitionDrain.cancellation(FOO_ID, 4));
            assertEquals(0, metrics.drainingPartitionCount());
            assertEquals(0, metrics.pendingDrainRemovals());
        }
    }

    @Test
    public void testDrainCancelledAndStartedAgainInOneDeltaStaysCounted() {
        try (ControllerMetadataMetrics metrics = activeMetrics()) {
            TopicImage draining = change(metrics, TOPIC_DELTA1.apply(), drainRecord(4, fenced(NOW - 1)));
            assertEquals(1, metrics.pendingDrainRemovals());
            change(metrics, draining,
                PartitionDrain.cancellation(FOO_ID, 4),
                drainRecord(4, inGrace(NOW + 100, NOW + 200)));
            assertEquals(1, metrics.drainingPartitionCount());
            // The new drain is in its grace period again, so its deadline does not count yet.
            assertEquals(0, metrics.pendingDrainRemovals());
        }
    }

    @Test
    public void testRemovalEndsTheDrain() {
        try (ControllerMetadataMetrics metrics = activeMetrics()) {
            TopicImage draining = change(metrics, TOPIC_DELTA1.apply(), drainRecord(4, fenced(NOW - 1)));
            assertEquals(1, metrics.drainingPartitionCount());
            assertEquals(1, metrics.pendingDrainRemovals());
            TopicImage removed = change(metrics, draining, removeRecord(4));
            assertEquals(0, metrics.drainingPartitionCount());
            assertEquals(0, metrics.pendingDrainRemovals());
            assertEquals(4, removed.partitions().size());
        }
    }

    @Test
    public void testDrainAndRemovalInOneDelta() {
        try (ControllerMetadataMetrics metrics = activeMetrics()) {
            change(metrics, TOPIC_DELTA1.apply(), drainRecord(4, fenced(NOW - 1)), removeRecord(4));
            assertEquals(0, metrics.drainingPartitionCount());
            assertEquals(0, metrics.pendingDrainRemovals());
        }
    }

    @Test
    public void testADeadlineCountsOnlyOnceTheWriteFenceIsRecorded() {
        try (ControllerMetadataMetrics metrics = activeMetrics()) {
            // The planned deadline has passed, but a fence that is recorded late will still move it.
            TopicImage image = change(metrics, TOPIC_DELTA1.apply(), drainRecord(4, inGrace(NOW - 200, NOW - 100)));
            assertEquals(1, metrics.drainingPartitionCount());
            assertEquals(0, metrics.pendingDrainRemovals());

            image = change(metrics, image, drainRecord(4, fenced(NOW + 100)));
            assertEquals(0, metrics.pendingDrainRemovals());
            change(metrics, image, drainRecord(4, fenced(NOW)));
            assertEquals(1, metrics.pendingDrainRemovals());
        }
    }

    @Test
    public void testAFencedDrainThatReturnsToTheGracePeriodIsNotPending() {
        try (ControllerMetadataMetrics metrics = activeMetrics()) {
            TopicImage image = change(metrics, TOPIC_DELTA1.apply(), drainRecord(4, fenced(NOW - 1)));
            assertEquals(1, metrics.pendingDrainRemovals());
            // Each record replaces the whole drain state.
            change(metrics, image, drainRecord(4, inGrace(NOW + 100, NOW + 200)));
            assertEquals(1, metrics.drainingPartitionCount());
            assertEquals(0, metrics.pendingDrainRemovals());
        }
    }

    @Test
    public void testCancellationClearsThePendingRemoval() {
        try (ControllerMetadataMetrics metrics = activeMetrics()) {
            TopicImage image = change(metrics, TOPIC_DELTA1.apply(),
                drainRecord(3, fenced(NOW - 1)), drainRecord(4, fenced(NOW - 1)));
            assertEquals(2, metrics.pendingDrainRemovals());
            change(metrics, image, PartitionDrain.cancellation(FOO_ID, 3));
            assertEquals(1, metrics.drainingPartitionCount());
            assertEquals(1, metrics.pendingDrainRemovals());
        }
    }

    @Test
    public void testCancellationOfAPartitionThatIsNotDrainingChangesNothing() {
        try (ControllerMetadataMetrics metrics = activeMetrics()) {
            change(metrics, TOPIC_DELTA1.apply(), PartitionDrain.cancellation(FOO_ID, 4));
            assertEquals(0, metrics.drainingPartitionCount());
            assertEquals(0, metrics.pendingDrainRemovals());
        }
    }

    @Test
    public void testRecreatedPartitionIsNeitherDrainingNorPending() {
        try (ControllerMetadataMetrics metrics = activeMetrics()) {
            TopicImage image = change(metrics, TOPIC_DELTA1.apply(), drainRecord(4, fenced(NOW - 1)));
            PartitionRecord recreated = new PartitionRecord().setTopicId(FOO_ID).setPartitionId(4).
                setReplicas(List.of(0, 1, 2)).setIsr(List.of(0, 1, 2)).setLeader(0).
                setLeaderEpoch(101).setStartLeaderEpoch(101).setStartOffset(7L);
            image = change(metrics, image, removeRecord(4), recreated);
            assertEquals(0, metrics.drainingPartitionCount());
            assertEquals(0, metrics.pendingDrainRemovals());
            assertEquals(5, image.partitions().size());
        }
    }

    @Test
    public void testLeaderChangeOfADrainingPartitionKeepsItsDeadline() {
        try (ControllerMetadataMetrics metrics = activeMetrics()) {
            TopicImage image = change(metrics, TOPIC_DELTA1.apply(), drainRecord(4, fenced(NOW - 1)));
            change(metrics, image, new PartitionChangeRecord().setTopicId(FOO_ID).setPartitionId(4).setLeader(0));
            assertEquals(1, metrics.drainingPartitionCount());
            assertEquals(1, metrics.pendingDrainRemovals());
        }
    }

    @Test
    public void testDeletedTopicTakesItsDrainsWithIt() {
        try (ControllerMetadataMetrics metrics = activeMetrics()) {
            TopicImage image = change(metrics, TOPIC_DELTA1.apply(),
                drainRecord(2, inGrace(NOW + 100, NOW + 200)),
                drainRecord(3, fenced(NOW - 1)),
                drainRecord(4, fenced(NOW - 1).confirmed(200).seal()));
            assertEquals(3, metrics.drainingPartitionCount());
            assertEquals(2, metrics.pendingDrainRemovals());

            ControllerMetricsChanges changes = new ControllerMetricsChanges();
            changes.handleDeletedTopic(image);
            assertEquals(-1, changes.globalTopicsChange());
            assertEquals(-5, changes.globalPartitionsChange());
            changes.apply(metrics);
            assertEquals(0, metrics.drainingPartitionCount());
            assertEquals(0, metrics.pendingDrainRemovals());
        }
    }

    @Test
    public void testNewTopicWithDrainsInTheSameDelta() {
        try (ControllerMetadataMetrics metrics = activeMetrics()) {
            // A catch-up delta can hold a topic's creation together with the start of a drain.
            TopicDelta delta = new TopicDelta(new TopicImage("foo", FOO_ID, Map.of()));
            TOPIC_DELTA1.apply().partitions().forEach((partitionId, partition) ->
                delta.replay((PartitionRecord) partition.toRecord(FOO_ID, partitionId,
                    new ImageWriterOptions.Builder(MetadataVersion.IBP_3_7_IV0).build()).message()));
            delta.replay(drainRecord(4, fenced(NOW - 1)));
            ControllerMetricsChanges changes = new ControllerMetricsChanges();
            changes.handleTopicChange(null, delta);
            changes.apply(metrics);
            assertEquals(1, changes.globalTopicsChange());
            assertEquals(5, changes.globalPartitionsChange());
            assertEquals(1, metrics.drainingPartitionCount());
            assertEquals(1, metrics.pendingDrainRemovals());
        }
    }
}
