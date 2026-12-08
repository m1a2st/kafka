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
package org.apache.kafka.common;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TopicPartitionInfoTest {
    private static final Node LEADER = new Node(0, "localhost", 9092);
    private static final Node FOLLOWER = new Node(1, "localhost", 9093);

    @Test
    void testFourArgumentConstructorIsActiveWithUnknownTimesAndNoElr() {
        TopicPartitionInfo info = new TopicPartitionInfo(3, LEADER, List.of(LEADER, FOLLOWER), List.of(LEADER));

        assertEquals(3, info.partition());
        assertEquals(LEADER, info.leader());
        assertEquals(List.of(LEADER, FOLLOWER), info.replicas());
        assertEquals(List.of(LEADER), info.isr());
        assertNull(info.elr());
        assertNull(info.lastKnownElr());
        assertFalse(info.isDraining());
        assertEquals(PartitionDrainState.NOT_DRAINING, info.drainState());
        assertEquals(OptionalLong.empty(), info.drainWriteFenceMs());
        assertEquals(OptionalLong.empty(), info.drainDeadlineMs());
    }

    @Test
    void testSixArgumentConstructorIsActiveWithUnknownTimes() {
        TopicPartitionInfo info = new TopicPartitionInfo(0, LEADER, List.of(LEADER), List.of(LEADER),
            List.of(FOLLOWER), List.of(LEADER, FOLLOWER));

        assertEquals(List.of(FOLLOWER), info.elr());
        assertEquals(List.of(LEADER, FOLLOWER), info.lastKnownElr());
        assertFalse(info.isDraining());
        assertEquals(PartitionDrainState.NOT_DRAINING, info.drainState());
        assertEquals(OptionalLong.empty(), info.drainWriteFenceMs());
        assertEquals(OptionalLong.empty(), info.drainDeadlineMs());
    }

    @Test
    void testSixAndNineArgumentConstructorsTolerateUnavailableElr() {
        TopicPartitionInfo six = new TopicPartitionInfo(0, LEADER, List.of(LEADER), List.of(LEADER), null, null);
        TopicPartitionInfo nine = new TopicPartitionInfo(0, LEADER, List.of(LEADER), List.of(LEADER), null, null,
            PartitionDrainState.NOT_DRAINING, -1L, -1L);
        TopicPartitionInfo four = new TopicPartitionInfo(0, LEADER, List.of(LEADER), List.of(LEADER));

        assertNull(six.elr());
        assertNull(six.lastKnownElr());
        assertNull(nine.elr());
        assertNull(nine.lastKnownElr());
        assertEquals(four, six);
        assertEquals(four, nine);
        assertEquals(four.hashCode(), six.hashCode());
        assertEquals(four.hashCode(), nine.hashCode());
        assertTrue(six.toString().contains("elr=N/A, lastKnownElr=N/A"));
    }

    @Test
    void testOlderConstructorsEqualTheNewConstructorWithDefaults() {
        TopicPartitionInfo six = new TopicPartitionInfo(0, LEADER, List.of(LEADER), List.of(LEADER), List.of(), List.of());
        TopicPartitionInfo nine = new TopicPartitionInfo(0, LEADER, List.of(LEADER), List.of(LEADER), List.of(), List.of(),
            PartitionDrainState.NOT_DRAINING, -1L, -1L);

        assertEquals(six, nine);
        assertEquals(six.hashCode(), nine.hashCode());
        assertEquals(six.toString(), nine.toString());
    }

    @Test
    void testLeaderMayBeAbsent() {
        TopicPartitionInfo info = new TopicPartitionInfo(0, null, List.of(LEADER), List.of(), List.of(), List.of(),
            PartitionDrainState.WRITES_FENCED, 10L, 20L);

        assertNull(info.leader());
        assertTrue(info.isDraining());
        assertTrue(info.toString().contains("leader=null"));
        assertEquals(info, new TopicPartitionInfo(0, null, List.of(LEADER), List.of(), List.of(), List.of(),
            PartitionDrainState.WRITES_FENCED, 10L, 20L));
    }

    @Test
    void testDrainStateIsRequired() {
        assertThrows(NullPointerException.class, () -> new TopicPartitionInfo(0, LEADER, List.of(LEADER),
            List.of(LEADER), List.of(), List.of(), null, 1L, 2L));
    }

    @ParameterizedTest
    @EnumSource(PartitionDrainState.class)
    void testIsDrainingIsTrueForEveryStateExceptNotDraining(PartitionDrainState state) {
        TopicPartitionInfo info = info(state, 100L, 200L);

        assertEquals(state, info.drainState());
        assertEquals(state != PartitionDrainState.NOT_DRAINING, info.isDraining());
    }

    @Test
    void testDrainTimesAreReturnedWhenKnown() {
        TopicPartitionInfo info = info(PartitionDrainState.WRITE_GRACE, 123456789L, 987654321L);

        assertEquals(OptionalLong.of(123456789L), info.drainWriteFenceMs());
        assertEquals(OptionalLong.of(987654321L), info.drainDeadlineMs());
    }

    @Test
    void testZeroIsAKnownTime() {
        TopicPartitionInfo info = info(PartitionDrainState.WRITES_FENCED, 0L, 0L);

        assertEquals(OptionalLong.of(0L), info.drainWriteFenceMs());
        assertEquals(OptionalLong.of(0L), info.drainDeadlineMs());
    }

    @Test
    void testSaturatedTimesAreKept() {
        TopicPartitionInfo info = info(PartitionDrainState.WRITE_GRACE, Long.MAX_VALUE, Long.MAX_VALUE);

        assertEquals(OptionalLong.of(Long.MAX_VALUE), info.drainWriteFenceMs());
        assertEquals(OptionalLong.of(Long.MAX_VALUE), info.drainDeadlineMs());
    }

    @ParameterizedTest
    @ValueSource(longs = {-1L, -2L, -1000L, Long.MIN_VALUE})
    void testNegativeTimesAreUnavailable(long unavailable) {
        TopicPartitionInfo info = info(PartitionDrainState.UNKNOWN, unavailable, unavailable);

        assertTrue(info.isDraining());
        assertEquals(OptionalLong.empty(), info.drainWriteFenceMs());
        assertEquals(OptionalLong.empty(), info.drainDeadlineMs());
        // Every negative value means the same thing, so it must not distinguish two descriptions.
        assertEquals(info(PartitionDrainState.UNKNOWN, -1L, -1L), info);
        assertEquals(info(PartitionDrainState.UNKNOWN, -1L, -1L).hashCode(), info.hashCode());
        assertEquals(info(PartitionDrainState.UNKNOWN, -1L, -1L).toString(), info.toString());
    }

    @Test
    void testTimesAreIndependentOfEachOther() {
        TopicPartitionInfo fenceOnly = info(PartitionDrainState.WRITE_GRACE, 50L, -1L);
        TopicPartitionInfo deadlineOnly = info(PartitionDrainState.WRITE_GRACE, -1L, 60L);

        assertEquals(OptionalLong.of(50L), fenceOnly.drainWriteFenceMs());
        assertEquals(OptionalLong.empty(), fenceOnly.drainDeadlineMs());
        assertEquals(OptionalLong.empty(), deadlineOnly.drainWriteFenceMs());
        assertEquals(OptionalLong.of(60L), deadlineOnly.drainDeadlineMs());
        assertNotEquals(fenceOnly, deadlineOnly);
    }

    @Test
    void testDrainStateAndTimesParticipateInEquality() {
        TopicPartitionInfo active = info(PartitionDrainState.NOT_DRAINING, -1L, -1L);
        TopicPartitionInfo draining = info(PartitionDrainState.WRITES_FENCED, 100L, 200L);
        TopicPartitionInfo same = info(PartitionDrainState.WRITES_FENCED, 100L, 200L);

        assertEquals(draining, same);
        assertEquals(draining.hashCode(), same.hashCode());
        assertEquals(draining, draining);
        assertNotEquals(active, draining);
        assertNotEquals(draining, info(PartitionDrainState.CONFIRMED, 100L, 200L));
        assertNotEquals(draining, info(PartitionDrainState.WRITES_FENCED, 101L, 200L));
        assertNotEquals(draining, info(PartitionDrainState.WRITES_FENCED, 100L, 201L));
        assertNotEquals(draining, null);
        assertNotEquals(draining, "draining");
    }

    @Test
    void testEveryPairOfStatesIsDistinct() {
        List<TopicPartitionInfo> infos = new ArrayList<>();
        for (PartitionDrainState state : PartitionDrainState.values())
            infos.add(info(state, 1L, 2L));

        for (int i = 0; i < infos.size(); i++) {
            for (int j = 0; j < infos.size(); j++) {
                if (i == j) {
                    assertEquals(infos.get(i), infos.get(j));
                } else {
                    assertNotEquals(infos.get(i), infos.get(j));
                }
            }
        }
    }

    @Test
    void testHashCodeIncludesTheDrainTimes() {
        TopicPartitionInfo draining = info(PartitionDrainState.WRITES_FENCED, 100L, 200L);

        // Not required by the contract of hashCode, but the times are meant to take part in it.
        assertNotEquals(draining.hashCode(), info(PartitionDrainState.WRITES_FENCED, 101L, 200L).hashCode());
        assertNotEquals(draining.hashCode(), info(PartitionDrainState.WRITES_FENCED, 100L, 201L).hashCode());
    }

    @Test
    void testExistingFieldsStillParticipateInEquality() {
        TopicPartitionInfo info = info(PartitionDrainState.SEALED, 1L, 2L);

        assertNotEquals(info, new TopicPartitionInfo(1, LEADER, List.of(LEADER), List.of(LEADER), List.of(), List.of(),
            PartitionDrainState.SEALED, 1L, 2L));
        assertNotEquals(info, new TopicPartitionInfo(0, FOLLOWER, List.of(LEADER), List.of(LEADER), List.of(), List.of(),
            PartitionDrainState.SEALED, 1L, 2L));
        assertNotEquals(info, new TopicPartitionInfo(0, LEADER, List.of(LEADER, FOLLOWER), List.of(LEADER), List.of(), List.of(),
            PartitionDrainState.SEALED, 1L, 2L));
        assertNotEquals(info, new TopicPartitionInfo(0, LEADER, List.of(LEADER), List.of(), List.of(), List.of(),
            PartitionDrainState.SEALED, 1L, 2L));
        assertNotEquals(info, new TopicPartitionInfo(0, LEADER, List.of(LEADER), List.of(LEADER), List.of(FOLLOWER), List.of(),
            PartitionDrainState.SEALED, 1L, 2L));
        assertNotEquals(info, new TopicPartitionInfo(0, LEADER, List.of(LEADER), List.of(LEADER), List.of(), List.of(FOLLOWER),
            PartitionDrainState.SEALED, 1L, 2L));
    }

    @Test
    void testStringOfAnActivePartitionHasNoDrainFields() {
        TopicPartitionInfo info = new TopicPartitionInfo(0, LEADER, List.of(LEADER), List.of(LEADER), List.of(), List.of());

        // The output for an active partition is the one from before partition deletion existed.
        assertEquals("(partition=0, leader=" + LEADER + ", replicas=" + LEADER + ", isr=" + LEADER +
            ", elr=, lastKnownElr=)", info.toString());
        assertFalse(info.toString().contains("drain"));
    }

    @ParameterizedTest
    @EnumSource(value = PartitionDrainState.class, mode = EnumSource.Mode.EXCLUDE, names = "NOT_DRAINING")
    void testStringOfADrainingPartitionNamesStateAndTimes(PartitionDrainState state) {
        TopicPartitionInfo info = info(state, 123456789L, 987654321L);

        assertTrue(info.toString().endsWith(", drainState=" + state + ", drainWriteFenceMs=123456789, drainDeadlineMs=987654321)"),
            info.toString());
        assertTrue(info.toString().startsWith("(partition=0, leader=" + LEADER));
    }

    @Test
    void testStringOfADrainingPartitionWithUnknownTimesUsesTheSentinel() {
        assertTrue(info(PartitionDrainState.UNKNOWN, -1L, -5L).toString()
            .endsWith(", drainState=UNKNOWN, drainWriteFenceMs=-1, drainDeadlineMs=-1)"));
    }

    @Test
    void testListsCannotBeModifiedThroughTheDescription() {
        List<Node> replicas = new ArrayList<>(List.of(LEADER));
        TopicPartitionInfo info = new TopicPartitionInfo(0, LEADER, replicas, new ArrayList<>(List.of(LEADER)),
            new ArrayList<>(), new ArrayList<>(), PartitionDrainState.WRITE_GRACE, 1L, 2L);

        assertThrows(UnsupportedOperationException.class, () -> info.replicas().add(FOLLOWER));
        assertThrows(UnsupportedOperationException.class, () -> info.isr().add(FOLLOWER));
        assertThrows(UnsupportedOperationException.class, () -> info.elr().add(FOLLOWER));
        assertThrows(UnsupportedOperationException.class, () -> info.lastKnownElr().add(FOLLOWER));
    }

    private static TopicPartitionInfo info(PartitionDrainState state, long writeFenceMs, long deadlineMs) {
        return new TopicPartitionInfo(0, LEADER, List.of(LEADER), List.of(LEADER), List.of(), List.of(),
            state, writeFenceMs, deadlineMs);
    }
}
