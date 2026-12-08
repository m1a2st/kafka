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

package org.apache.kafka.metadata;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.metadata.PartitionDrain.State;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PartitionDrainTest {
    private static final Uuid TOPIC_ID = Uuid.fromString("dB5kTnD0QDGXM1r_xVqR5g");
    private static final long NOW = 1_000_000L;
    private static final long GRACE = 600_000L;
    private static final long TIMEOUT = 3_600_000L;

    private static PartitionDrain inGrace() {
        return PartitionDrain.start(NOW, GRACE, TIMEOUT);
    }

    private static PartitionDrain fenced() {
        return inGrace().fenced(NOW + GRACE);
    }

    private static PartitionDrain confirmed(int partitionEpoch) {
        return fenced().confirmed(partitionEpoch);
    }

    private static PartitionDrain sealed(int partitionEpoch) {
        return confirmed(partitionEpoch).seal();
    }

    private static PartitionDrain readyForRemoval(int partitionEpoch, long finalOffset) {
        return sealed(partitionEpoch).withFinalOffset(finalOffset);
    }

    /**
     * One drain for each step of the lifecycle.
     */
    static Stream<PartitionDrain> everyStep() {
        return Stream.of(
            inGrace(),
            PartitionDrain.start(NOW, 0, TIMEOUT),
            PartitionDrain.start(NOW, 0, 0),
            fenced(),
            confirmed(0),
            confirmed(7),
            sealed(7),
            fenced().seal(),
            readyForRemoval(7, 0L),
            readyForRemoval(7, 12345L),
            PartitionDrain.start(NOW, Long.MAX_VALUE, Long.MAX_VALUE));
    }

    // ---- start

    @Test
    public void testStartBeginsWithTheWriteGracePeriod() {
        PartitionDrain drain = PartitionDrain.start(NOW, GRACE, TIMEOUT);
        assertEquals(NOW + GRACE, drain.writeFenceMs());
        assertEquals(NOW + GRACE + TIMEOUT, drain.deadlineMs());
        assertFalse(drain.writesFenced());
        assertEquals(PartitionDrain.NO_CONFIRMATION, drain.confirmedPartitionEpoch());
        assertFalse(drain.sealed());
        assertEquals(PartitionDrain.NO_FINAL_OFFSET, drain.finalOffset());
        assertFalse(drain.hasFinalOffset());
    }

    @Test
    public void testZeroGraceFencesInTheAcceptingRecord() {
        PartitionDrain drain = PartitionDrain.start(NOW, 0, TIMEOUT);
        assertTrue(drain.writesFenced());
        assertEquals(NOW, drain.writeFenceMs());
        assertEquals(NOW + TIMEOUT, drain.deadlineMs());
        assertEquals(State.WRITES_FENCED, drain.state(0));
    }

    @Test
    public void testOneMillisecondOfGraceIsStillAGracePeriod() {
        PartitionDrain drain = PartitionDrain.start(NOW, 1, TIMEOUT);
        assertFalse(drain.writesFenced());
        assertEquals(NOW + 1, drain.writeFenceMs());
        assertEquals(State.WRITE_GRACE, drain.state(0));
    }

    @Test
    public void testZeroTimeoutMakesTheDeadlineTheFenceTime() {
        PartitionDrain drain = PartitionDrain.start(NOW, GRACE, 0);
        assertFalse(drain.writesFenced());
        assertEquals(NOW + GRACE, drain.writeFenceMs());
        assertEquals(drain.writeFenceMs(), drain.deadlineMs());
    }

    @Test
    public void testZeroGraceAndZeroTimeout() {
        PartitionDrain drain = PartitionDrain.start(NOW, 0, 0);
        assertTrue(drain.writesFenced());
        assertEquals(NOW, drain.writeFenceMs());
        assertEquals(NOW, drain.deadlineMs());
    }

    static Stream<Arguments> intervals() {
        long[] values = {0L, 1L, 1000L, GRACE, TIMEOUT, Long.MAX_VALUE - NOW - 1, Long.MAX_VALUE - NOW,
            Long.MAX_VALUE - NOW + 1, Long.MAX_VALUE - 1, Long.MAX_VALUE};
        List<Arguments> arguments = new ArrayList<>();
        for (long grace : values) {
            for (long timeout : values) {
                arguments.add(Arguments.of(grace, timeout));
            }
        }
        return arguments.stream();
    }

    @ParameterizedTest
    @MethodSource("intervals")
    public void testTheTwoIntervalsAreConsecutiveAndSaturate(long graceMs, long timeoutMs) {
        PartitionDrain drain = PartitionDrain.start(NOW, graceMs, timeoutMs);
        long expectedFence = graceMs > Long.MAX_VALUE - NOW ? Long.MAX_VALUE : NOW + graceMs;
        long expectedDeadline = timeoutMs > Long.MAX_VALUE - expectedFence ? Long.MAX_VALUE : expectedFence + timeoutMs;
        assertEquals(expectedFence, drain.writeFenceMs());
        assertEquals(expectedDeadline, drain.deadlineMs());
        assertTrue(drain.deadlineMs() >= drain.writeFenceMs());
        assertEquals(graceMs == 0, drain.writesFenced());
        // A saturated time is still a drain, never the negative value that cancels one.
        assertTrue(PartitionDrain.isDrain(drain.toRecord(TOPIC_ID, 0)));
    }

    @Test
    public void testSaturatedFenceTimeSaturatesTheDeadline() {
        PartitionDrain drain = PartitionDrain.start(NOW, Long.MAX_VALUE, 1);
        assertEquals(Long.MAX_VALUE, drain.writeFenceMs());
        assertEquals(Long.MAX_VALUE, drain.deadlineMs());
    }

    @Test
    public void testSaturatedDeadlineKeepsTheFenceTime() {
        PartitionDrain drain = PartitionDrain.start(NOW, GRACE, Long.MAX_VALUE);
        assertEquals(NOW + GRACE, drain.writeFenceMs());
        assertEquals(Long.MAX_VALUE, drain.deadlineMs());
    }

    @Test
    public void testStartAtTheEndOfTime() {
        PartitionDrain drain = PartitionDrain.start(Long.MAX_VALUE, 1, 1);
        assertEquals(Long.MAX_VALUE, drain.writeFenceMs());
        assertEquals(Long.MAX_VALUE, drain.deadlineMs());
        assertFalse(drain.writesFenced());
    }

    // ---- fenced

    @Test
    public void testFenceAtThePlannedTimeKeepsBothTimes() {
        PartitionDrain drain = inGrace().fenced(NOW + GRACE);
        assertTrue(drain.writesFenced());
        assertEquals(NOW + GRACE, drain.writeFenceMs());
        assertEquals(NOW + GRACE + TIMEOUT, drain.deadlineMs());
        assertEquals(PartitionDrain.NO_CONFIRMATION, drain.confirmedPartitionEpoch());
        assertFalse(drain.sealed());
        assertFalse(drain.hasFinalOffset());
    }

    @ParameterizedTest
    @ValueSource(longs = {1L, 29_999L, 30_000L, 86_400_000L})
    public void testLateFenceMovesTheDeadlineByTheDelay(long delayMs) {
        PartitionDrain drain = inGrace().fenced(NOW + GRACE + delayMs);
        assertTrue(drain.writesFenced());
        assertEquals(NOW + GRACE + delayMs, drain.writeFenceMs());
        assertEquals(NOW + GRACE + delayMs + TIMEOUT, drain.deadlineMs());
        // The full drain interval follows the fence.
        assertEquals(TIMEOUT, drain.deadlineMs() - drain.writeFenceMs());
    }

    @Test
    public void testLateFenceOfAZeroTimeoutDrainKeepsTheDeadlineAtTheFence() {
        PartitionDrain drain = PartitionDrain.start(NOW, GRACE, 0).fenced(NOW + GRACE + 500);
        assertEquals(NOW + GRACE + 500, drain.writeFenceMs());
        assertEquals(drain.writeFenceMs(), drain.deadlineMs());
    }

    @Test
    public void testLateFenceCannotOverflowTheDeadline() {
        PartitionDrain drain = PartitionDrain.start(NOW, GRACE, Long.MAX_VALUE).fenced(NOW + GRACE + 1_000_000);
        assertEquals(NOW + GRACE + 1_000_000, drain.writeFenceMs());
        assertEquals(Long.MAX_VALUE, drain.deadlineMs());

        PartitionDrain almost = PartitionDrain.start(NOW, GRACE, Long.MAX_VALUE - NOW - GRACE - 10).fenced(NOW + GRACE + 11);
        assertEquals(Long.MAX_VALUE, almost.deadlineMs());
        PartitionDrain exactly = PartitionDrain.start(NOW, GRACE, Long.MAX_VALUE - NOW - GRACE - 10).fenced(NOW + GRACE + 10);
        assertEquals(Long.MAX_VALUE, exactly.deadlineMs());
        PartitionDrain below = PartitionDrain.start(NOW, GRACE, Long.MAX_VALUE - NOW - GRACE - 10).fenced(NOW + GRACE + 9);
        assertEquals(Long.MAX_VALUE - 1, below.deadlineMs());
    }

    @Test
    public void testFenceBeforeThePlannedTimeNeverMovesTheTimesEarlier() {
        PartitionDrain drain = inGrace().fenced(NOW + 1);
        assertTrue(drain.writesFenced());
        assertEquals(NOW + GRACE, drain.writeFenceMs());
        assertEquals(NOW + GRACE + TIMEOUT, drain.deadlineMs());
    }

    @Test
    public void testFencingAFencedDrainChangesNothing() {
        PartitionDrain fenced = fenced();
        assertSame(fenced, fenced.fenced(NOW + GRACE + 1_000_000));
        PartitionDrain confirmed = confirmed(3);
        assertSame(confirmed, confirmed.fenced(Long.MAX_VALUE));
        PartitionDrain sealed = readyForRemoval(3, 10L);
        assertSame(sealed, sealed.fenced(Long.MAX_VALUE));
        PartitionDrain immediate = PartitionDrain.start(NOW, 0, TIMEOUT);
        assertSame(immediate, immediate.fenced(NOW + 1_000));
    }

    // ---- confirmed

    @Test
    public void testConfirmationKeepsEverythingElse() {
        PartitionDrain fenced = fenced();
        PartitionDrain confirmed = fenced.confirmed(7);
        assertEquals(7, confirmed.confirmedPartitionEpoch());
        assertEquals(fenced.deadlineMs(), confirmed.deadlineMs());
        assertEquals(fenced.writeFenceMs(), confirmed.writeFenceMs());
        assertTrue(confirmed.writesFenced());
        assertFalse(confirmed.sealed());
        assertFalse(confirmed.hasFinalOffset());
    }

    @Test
    public void testConfirmationAppliesOnlyToItsPartitionEpoch() {
        PartitionDrain confirmed = confirmed(7);
        assertTrue(confirmed.isConfirmedAt(7));
        assertFalse(confirmed.isConfirmedAt(6));
        assertFalse(confirmed.isConfirmedAt(8));
        assertFalse(confirmed.isConfirmedAt(0));
    }

    @Test
    public void testPartitionEpochZeroIsARealConfirmation() {
        PartitionDrain confirmed = confirmed(0);
        assertTrue(confirmed.isConfirmedAt(0));
        assertEquals(State.CONFIRMED, confirmed.state(0));
        assertNotEquals(fenced(), confirmed);
    }

    @Test
    public void testAnUnconfirmedDrainIsConfirmedAtNoEpoch() {
        PartitionDrain fenced = fenced();
        assertFalse(fenced.isConfirmedAt(0));
        assertFalse(fenced.isConfirmedAt(7));
        // Not even at the value that stands for "no confirmation".
        assertFalse(fenced.isConfirmedAt(PartitionDrain.NO_CONFIRMATION));
    }

    @Test
    public void testALaterConfirmationReplacesTheEarlierOne() {
        PartitionDrain renewed = confirmed(7).confirmed(9);
        assertEquals(9, renewed.confirmedPartitionEpoch());
        assertFalse(renewed.isConfirmedAt(7));
        assertTrue(renewed.isConfirmedAt(9));
    }

    // ---- seal and final offset

    @Test
    public void testSealKeepsTimesAndConfirmation() {
        PartitionDrain confirmed = confirmed(7);
        PartitionDrain sealed = confirmed.seal();
        assertTrue(sealed.sealed());
        assertTrue(sealed.writesFenced());
        assertEquals(7, sealed.confirmedPartitionEpoch());
        assertEquals(confirmed.deadlineMs(), sealed.deadlineMs());
        assertEquals(confirmed.writeFenceMs(), sealed.writeFenceMs());
        assertFalse(sealed.hasFinalOffset());
    }

    @Test
    public void testAPartitionInItsGracePeriodCannotBeSealed() {
        assertThrows(IllegalArgumentException.class, () -> inGrace().seal());
    }

    @ParameterizedTest
    @ValueSource(longs = {0L, 1L, 100L, Long.MAX_VALUE})
    public void testFinalOffsetOfASealedPartition(long finalOffset) {
        PartitionDrain sealed = sealed(7);
        PartitionDrain ready = sealed.withFinalOffset(finalOffset);
        assertTrue(ready.hasFinalOffset());
        assertEquals(finalOffset, ready.finalOffset());
        assertTrue(ready.sealed());
        assertEquals(sealed.deadlineMs(), ready.deadlineMs());
        assertEquals(sealed.writeFenceMs(), ready.writeFenceMs());
        assertEquals(7, ready.confirmedPartitionEpoch());
    }

    @Test
    public void testOnlyASealedPartitionHasAFinalOffset() {
        assertThrows(IllegalArgumentException.class, () -> inGrace().withFinalOffset(10L));
        assertThrows(IllegalArgumentException.class, () -> fenced().withFinalOffset(10L));
        assertThrows(IllegalArgumentException.class, () -> confirmed(7).withFinalOffset(0L));
    }

    // ---- state

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 7, Integer.MAX_VALUE})
    public void testStateDuringTheGracePeriodDoesNotDependOnThePartitionEpoch(int partitionEpoch) {
        assertEquals(State.WRITE_GRACE, inGrace().state(partitionEpoch));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 7, Integer.MAX_VALUE})
    public void testStateOfAFencedDrainWithoutConfirmation(int partitionEpoch) {
        assertEquals(State.WRITES_FENCED, fenced().state(partitionEpoch));
    }

    @ParameterizedTest
    @CsvSource({
        "7, 7, CONFIRMED",
        "7, 6, WRITES_FENCED",
        "7, 8, WRITES_FENCED",
        "0, 0, CONFIRMED",
        "0, 1, WRITES_FENCED",
        "5, 0, WRITES_FENCED"
    })
    public void testAConfirmationCountsOnlyAtItsPartitionEpoch(int confirmedEpoch, int partitionEpoch, State expected) {
        assertEquals(expected, confirmed(confirmedEpoch).state(partitionEpoch));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 6, 7, 8, Integer.MAX_VALUE})
    public void testASealedPartitionStaysSealedWhenItsEpochChanges(int partitionEpoch) {
        assertEquals(State.SEALED, sealed(7).state(partitionEpoch));
        assertEquals(State.SEALED, fenced().seal().state(partitionEpoch));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 6, 7, 8, Integer.MAX_VALUE})
    public void testAFinalOffsetMakesASealedPartitionReadyForRemoval(int partitionEpoch) {
        assertEquals(State.READY_FOR_REMOVAL, readyForRemoval(7, 0L).state(partitionEpoch));
        assertEquals(State.READY_FOR_REMOVAL, readyForRemoval(7, 99L).state(partitionEpoch));
    }

    @Test
    public void testStateIdsAreTheProtocolValues() {
        assertEquals(0, State.NOT_DRAINING.id());
        assertEquals(1, State.WRITE_GRACE.id());
        assertEquals(2, State.WRITES_FENCED.id());
        assertEquals(3, State.CONFIRMED.id());
        assertEquals(4, State.SEALED.id());
        assertEquals(5, State.READY_FOR_REMOVAL.id());
        assertEquals(6, State.values().length);
        assertEquals(6, Arrays.stream(State.values()).map(State::id).collect(Collectors.toSet()).size());
    }

    @Test
    public void testADrainNeverReportsNotDraining() {
        everyStep().forEach(drain -> {
            for (int partitionEpoch : new int[] {0, 7, 100}) {
                assertNotEquals(State.NOT_DRAINING, drain.state(partitionEpoch));
            }
        });
    }

    // ---- records

    @ParameterizedTest
    @MethodSource("everyStep")
    public void testRecordRoundTrip(PartitionDrain drain) {
        PartitionDrainingRecord record = drain.toRecord(TOPIC_ID, 4);
        assertEquals(TOPIC_ID, record.topicId());
        assertEquals(4, record.partitionId());
        assertEquals(drain.deadlineMs(), record.deadlineMs());
        assertEquals(drain.writeFenceMs(), record.writeFenceMs());
        assertEquals(drain.writesFenced(), record.writesFenced());
        assertEquals(drain.confirmedPartitionEpoch(), record.confirmedPartitionEpoch());
        assertEquals(drain.sealed(), record.sealed());
        assertEquals(drain.finalOffset(), record.finalOffset());
        assertTrue(PartitionDrain.isDrain(record));
        assertEquals(drain, PartitionDrain.fromRecord(record));
    }

    @ParameterizedTest
    @MethodSource("everyStep")
    public void testSerializedRecordRoundTrip(PartitionDrain drain) {
        PartitionDrainingRecord record = drain.toRecord(TOPIC_ID, 4);
        PartitionDrainingRecord parsed = new PartitionDrainingRecord(
            new ByteBufferAccessor(MessageUtil.toByteBufferAccessor(record, (short) 0).buffer()), (short) 0);
        assertEquals(record, parsed);
        assertEquals(drain, PartitionDrain.fromRecord(parsed));
    }

    @Test
    public void testCancellationRecord() {
        PartitionDrainingRecord record = PartitionDrain.cancellation(TOPIC_ID, 4);
        assertEquals(TOPIC_ID, record.topicId());
        assertEquals(4, record.partitionId());
        assertEquals(-1L, record.deadlineMs());
        assertEquals(-1L, record.writeFenceMs());
        // A cancellation lifts the fence and the seal and discards the confirmation and the final offset.
        assertFalse(record.writesFenced());
        assertFalse(record.sealed());
        assertEquals(PartitionDrain.NO_CONFIRMATION, record.confirmedPartitionEpoch());
        assertEquals(PartitionDrain.NO_FINAL_OFFSET, record.finalOffset());
        assertFalse(PartitionDrain.isDrain(record));
    }

    @Test
    public void testSerializedCancellationRoundTrip() {
        PartitionDrainingRecord record = PartitionDrain.cancellation(TOPIC_ID, 4);
        PartitionDrainingRecord parsed = new PartitionDrainingRecord(
            new ByteBufferAccessor(MessageUtil.toByteBufferAccessor(record, (short) 0).buffer()), (short) 0);
        assertEquals(record, parsed);
        assertFalse(PartitionDrain.isDrain(parsed));
    }

    @Test
    public void testACancellationIsNotADrain() {
        assertThrows(IllegalArgumentException.class,
            () -> PartitionDrain.fromRecord(PartitionDrain.cancellation(TOPIC_ID, 4)));
    }

    @Test
    public void testIsDrainDependsOnlyOnTheDeadline() {
        PartitionDrainingRecord record = new PartitionDrainingRecord().setTopicId(TOPIC_ID).setPartitionId(1);
        assertTrue(PartitionDrain.isDrain(record.setDeadlineMs(0L)));
        assertTrue(PartitionDrain.isDrain(record.setDeadlineMs(1L)));
        assertTrue(PartitionDrain.isDrain(record.setDeadlineMs(Long.MAX_VALUE)));
        assertFalse(PartitionDrain.isDrain(record.setDeadlineMs(-1L)));
        assertFalse(PartitionDrain.isDrain(record.setDeadlineMs(Long.MIN_VALUE)));
    }

    @Test
    public void testRecordDefaults() {
        PartitionDrainingRecord record = new PartitionDrainingRecord();
        assertEquals(PartitionDrain.NO_CONFIRMATION, record.confirmedPartitionEpoch());
        assertEquals(PartitionDrain.NO_FINAL_OFFSET, record.finalOffset());
        assertFalse(record.writesFenced());
        assertFalse(record.sealed());
        PartitionDrain drain = PartitionDrain.fromRecord(record);
        assertEquals(State.WRITE_GRACE, drain.state(0));
    }

    // ---- validation

    @Test
    public void testNegativeDeadlineIsRejected() {
        assertThrows(IllegalArgumentException.class,
            () -> new PartitionDrain(-1L, 0L, false, PartitionDrain.NO_CONFIRMATION, false, PartitionDrain.NO_FINAL_OFFSET));
        assertThrows(IllegalArgumentException.class,
            () -> new PartitionDrain(Long.MIN_VALUE, 0L, false, PartitionDrain.NO_CONFIRMATION, false, PartitionDrain.NO_FINAL_OFFSET));
    }

    @Test
    public void testNegativeWriteFenceTimeIsRejected() {
        assertThrows(IllegalArgumentException.class,
            () -> new PartitionDrain(10L, -1L, false, PartitionDrain.NO_CONFIRMATION, false, PartitionDrain.NO_FINAL_OFFSET));
    }

    @Test
    public void testSealWithoutFenceIsRejected() {
        assertThrows(IllegalArgumentException.class,
            () -> new PartitionDrain(10L, 5L, false, 3, true, PartitionDrain.NO_FINAL_OFFSET));
    }

    @Test
    public void testFinalOffsetWithoutSealIsRejected() {
        assertThrows(IllegalArgumentException.class,
            () -> new PartitionDrain(10L, 5L, true, 3, false, 0L));
        assertThrows(IllegalArgumentException.class,
            () -> new PartitionDrain(10L, 5L, false, PartitionDrain.NO_CONFIRMATION, false, 100L));
    }

    @Test
    public void testValuesBelowTheSentinelsAreRejected() {
        assertThrows(IllegalArgumentException.class,
            () -> new PartitionDrain(10L, 5L, true, -2, false, PartitionDrain.NO_FINAL_OFFSET));
        assertThrows(IllegalArgumentException.class,
            () -> new PartitionDrain(10L, 5L, true, 3, true, -2L));
        assertThrows(IllegalArgumentException.class,
            () -> new PartitionDrain(10L, 5L, true, 3, false, -2L));
    }

    @Test
    public void testBoundaryValuesAreAccepted() {
        PartitionDrain zero = new PartitionDrain(0L, 0L, false, PartitionDrain.NO_CONFIRMATION, false, PartitionDrain.NO_FINAL_OFFSET);
        assertEquals(State.WRITE_GRACE, zero.state(0));
        PartitionDrain max = new PartitionDrain(Long.MAX_VALUE, Long.MAX_VALUE, true, Integer.MAX_VALUE, true, Long.MAX_VALUE);
        assertEquals(State.READY_FOR_REMOVAL, max.state(0));
        // A sealed partition needs no confirmation in its record: the seal is what counts from then on.
        PartitionDrain sealedWithoutConfirmation = new PartitionDrain(10L, 5L, true, PartitionDrain.NO_CONFIRMATION, true, 0L);
        assertEquals(State.READY_FOR_REMOVAL, sealedWithoutConfirmation.state(0));
    }

    @Test
    public void testEquality() {
        assertEquals(inGrace(), inGrace());
        assertEquals(inGrace().hashCode(), inGrace().hashCode());
        assertNotEquals(inGrace(), fenced());
        assertNotEquals(fenced(), confirmed(7));
        assertNotEquals(confirmed(7), confirmed(8));
        assertNotEquals(confirmed(7), sealed(7));
        assertNotEquals(sealed(7), readyForRemoval(7, 0L));
        assertNotEquals(readyForRemoval(7, 0L), readyForRemoval(7, 1L));
    }
}
