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
package org.apache.kafka.server.common;

import org.apache.kafka.common.TopicPartition;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashSet;
import java.util.OptionalLong;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StopPartitionTest {
    private static final TopicPartition PARTITION = new TopicPartition("orders", 3);

    @Test
    void testFourArgumentConstructorDeletesTheWholeRemoteLog() {
        StopPartition stop = new StopPartition(PARTITION, true, true, false);

        assertEquals(PARTITION, stop.topicPartition);
        assertTrue(stop.deleteLocalLog);
        assertTrue(stop.deleteRemoteLog);
        assertFalse(stop.stopRemoteLogMetadataManager);
        assertEquals(OptionalLong.empty(), stop.remoteLogDeletionEndOffset, "Empty means every remote segment");
    }

    @Test
    void testFiveArgumentConstructorKeepsTheBound() {
        StopPartition stop = new StopPartition(PARTITION, true, true, true, OptionalLong.of(1234L));

        assertEquals(PARTITION, stop.topicPartition);
        assertTrue(stop.deleteLocalLog);
        assertTrue(stop.deleteRemoteLog);
        assertTrue(stop.stopRemoteLogMetadataManager);
        assertEquals(OptionalLong.of(1234L), stop.remoteLogDeletionEndOffset);
    }

    @Test
    void testBoundIsRequired() {
        assertThrows(NullPointerException.class, () -> new StopPartition(PARTITION, true, true, false, null));
    }

    @Test
    void testBothConstructorsAgreeWithoutABound() {
        StopPartition four = new StopPartition(PARTITION, true, false, true);
        StopPartition five = new StopPartition(PARTITION, true, false, true, OptionalLong.empty());

        assertEquals(four, five);
        assertEquals(four.hashCode(), five.hashCode());
        assertEquals(four.toString(), five.toString());
    }

    @ParameterizedTest
    @ValueSource(longs = {0L, 1L, 1234L, Long.MAX_VALUE})
    void testBoundParticipatesInEquality(long endOffset) {
        StopPartition bounded = new StopPartition(PARTITION, true, true, false, OptionalLong.of(endOffset));
        StopPartition same = new StopPartition(PARTITION, true, true, false, OptionalLong.of(endOffset));
        StopPartition unbounded = new StopPartition(PARTITION, true, true, false);

        assertEquals(bounded, same);
        assertEquals(bounded.hashCode(), same.hashCode());
        // Deleting below an offset and deleting everything are different requests, also for offset 0.
        assertNotEquals(bounded, unbounded);
        assertNotEquals(unbounded, bounded);
        assertNotEquals(bounded, new StopPartition(PARTITION, true, true, false, OptionalLong.of(endOffset - 1)));
    }

    @Test
    void testBoundParticipatesInHashCode() {
        StopPartition bounded = new StopPartition(PARTITION, true, true, false, OptionalLong.of(10L));

        assertNotEquals(bounded.hashCode(), new StopPartition(PARTITION, true, true, false, OptionalLong.of(11L)).hashCode());
        assertNotEquals(bounded.hashCode(), new StopPartition(PARTITION, true, true, false).hashCode());
    }

    @Test
    void testExistingFieldsStillParticipateInEquality() {
        StopPartition stop = new StopPartition(PARTITION, true, true, true, OptionalLong.of(10L));

        assertEquals(stop, stop);
        assertNotEquals(stop, null);
        assertNotEquals(stop, "orders-3");
        assertNotEquals(stop, new StopPartition(new TopicPartition("orders", 4), true, true, true, OptionalLong.of(10L)));
        assertNotEquals(stop, new StopPartition(new TopicPartition("payments", 3), true, true, true, OptionalLong.of(10L)));
        assertNotEquals(stop, new StopPartition(PARTITION, false, true, true, OptionalLong.of(10L)));
        assertNotEquals(stop, new StopPartition(PARTITION, true, false, true, OptionalLong.of(10L)));
        assertNotEquals(stop, new StopPartition(PARTITION, true, true, false, OptionalLong.of(10L)));
    }

    @Test
    void testRequestsThatDifferOnlyInTheBoundAreKeptApartInASet() {
        Set<StopPartition> requests = new HashSet<>();
        requests.add(new StopPartition(PARTITION, true, true, false));
        requests.add(new StopPartition(PARTITION, true, true, false, OptionalLong.empty()));
        requests.add(new StopPartition(PARTITION, true, true, false, OptionalLong.of(5L)));
        requests.add(new StopPartition(PARTITION, true, true, false, OptionalLong.of(5L)));
        requests.add(new StopPartition(PARTITION, true, true, false, OptionalLong.of(6L)));

        assertEquals(3, requests.size());
    }

    @Test
    void testStringWithoutABoundIsUnchanged() {
        assertEquals("StopPartition(topicPartition=orders-3, deleteLocalLog=true, deleteRemoteLog=false, " +
            "stopRemoteLogMetadataManager=true)", new StopPartition(PARTITION, true, false, true).toString());
    }

    @Test
    void testStringNamesTheBound() {
        assertEquals("StopPartition(topicPartition=orders-3, deleteLocalLog=true, deleteRemoteLog=true, " +
            "stopRemoteLogMetadataManager=false, remoteLogDeletionEndOffset=42)",
            new StopPartition(PARTITION, true, true, false, OptionalLong.of(42L)).toString());
        assertTrue(new StopPartition(PARTITION, true, true, false, OptionalLong.of(0L)).toString()
            .endsWith("remoteLogDeletionEndOffset=0)"));
    }
}
