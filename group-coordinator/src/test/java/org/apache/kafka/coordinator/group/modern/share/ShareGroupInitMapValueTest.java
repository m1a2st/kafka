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
package org.apache.kafka.coordinator.group.modern.share;

import org.apache.kafka.coordinator.group.modern.share.ShareGroup.InitMapValue;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The start leader epochs that the share-group initialization state keeps for its partitions.
 */
public class ShareGroupInitMapValueTest {
    private static final String TOPIC = "topic";
    private static final long TIMESTAMP = 123L;

    @Test
    public void testValueWithoutEpochsHasTheEpochZeroForEveryPartition() {
        InitMapValue value = new InitMapValue(TOPIC, Set.of(0, 1, 2), TIMESTAMP);

        assertEquals(Map.of(), value.startLeaderEpochs());
        assertEquals(0, value.startLeaderEpoch(0));
        assertEquals(0, value.startLeaderEpoch(2));
        assertEquals(new InitMapValue(TOPIC, Set.of(0, 1, 2), TIMESTAMP, Map.of()), value);
    }

    @Test
    public void testEpochOfAPartitionThatTheValueDoesNotHoldIsZero() {
        InitMapValue value = new InitMapValue(TOPIC, Set.of(0, 1), TIMESTAMP, Map.of(1, 4));

        assertEquals(4, value.startLeaderEpoch(1));
        assertEquals(0, value.startLeaderEpoch(7));
        assertEquals(0, value.startLeaderEpoch(-1));
    }

    @Test
    public void testOnlyEpochsAboveZeroAreStored() {
        Map<Integer, Integer> epochs = new HashMap<>();
        epochs.put(0, 0);
        epochs.put(1, 3);
        epochs.put(2, -1);
        epochs.put(3, Integer.MAX_VALUE);

        InitMapValue value = new InitMapValue(TOPIC, Set.of(0, 1, 2, 3), TIMESTAMP, epochs);

        // Zero is the start leader epoch of a partition whose ID was never created again. It is the default.
        assertEquals(Map.of(1, 3, 3, Integer.MAX_VALUE), value.startLeaderEpochs());
        assertEquals(0, value.startLeaderEpoch(0));
        assertEquals(0, value.startLeaderEpoch(2));
        assertEquals(new InitMapValue(TOPIC, Set.of(0, 1, 2, 3), TIMESTAMP, Map.of(1, 3, 3, Integer.MAX_VALUE)), value);
    }

    @Test
    public void testEpochsOfPartitionsThatTheValueDoesNotHoldAreDropped() {
        InitMapValue value = new InitMapValue(TOPIC, Set.of(0, 1), TIMESTAMP, Map.of(1, 3, 5, 9));

        assertEquals(Map.of(1, 3), value.startLeaderEpochs());
        assertEquals(0, value.startLeaderEpoch(5));
    }

    @Test
    public void testEpochsAreCopiedAndCannotBeModified() {
        Map<Integer, Integer> epochs = new HashMap<>(Map.of(1, 3));
        InitMapValue value = new InitMapValue(TOPIC, Set.of(0, 1), TIMESTAMP, epochs);

        epochs.put(0, 8);
        epochs.put(1, 9);

        assertEquals(Map.of(1, 3), value.startLeaderEpochs());
        assertThrows(UnsupportedOperationException.class, () -> value.startLeaderEpochs().put(0, 2));
        assertThrows(UnsupportedOperationException.class, () -> value.partitions().add(5));
    }

    @Test
    public void testValuesThatDifferOnlyInAnEpochAreNotEqual() {
        InitMapValue value = new InitMapValue(TOPIC, Set.of(0, 1), TIMESTAMP, Map.of(1, 3));

        assertNotEquals(new InitMapValue(TOPIC, Set.of(0, 1), TIMESTAMP, Map.of(1, 4)), value);
        assertNotEquals(new InitMapValue(TOPIC, Set.of(0, 1), TIMESTAMP), value);
        assertNotEquals(new InitMapValue(TOPIC, Set.of(0, 1), TIMESTAMP, Map.of(0, 3)), value);
        assertEquals(new InitMapValue(TOPIC, new HashSet<>(Set.of(1, 0)), TIMESTAMP, new HashMap<>(Map.of(1, 3))), value);
    }

    @Test
    public void testAddedPartitionsHaveTheEpochZero() {
        InitMapValue value = new InitMapValue(TOPIC, Set.of(0, 1), TIMESTAMP, Map.of(1, 3));

        InitMapValue added = value.withAddedPartitions(Set.of(2, 3));

        assertEquals(Set.of(0, 1, 2, 3), added.partitions());
        assertEquals(Map.of(1, 3), added.startLeaderEpochs());
        assertEquals(TOPIC, added.name());
        assertEquals(TIMESTAMP, added.timestamp());
        // The original value is unchanged.
        assertEquals(Set.of(0, 1), value.partitions());
    }

    @Test
    public void testAddingAPartitionThatTheValueHoldsKeepsItsEpoch() {
        InitMapValue value = new InitMapValue(TOPIC, Set.of(0, 1), TIMESTAMP, Map.of(1, 3));

        InitMapValue added = value.withAddedPartitions(Set.of(1));

        assertEquals(value, added);
        assertEquals(3, added.startLeaderEpoch(1));
    }

    @Test
    public void testRemovedPartitionsLoseTheirEpochs() {
        InitMapValue value = new InitMapValue(TOPIC, Set.of(0, 1, 2), TIMESTAMP, Map.of(1, 3, 2, 5));

        InitMapValue removed = value.withRemovedPartitions(Set.of(2, 9));

        assertEquals(Set.of(0, 1), removed.partitions());
        assertEquals(Map.of(1, 3), removed.startLeaderEpochs());
        assertEquals(0, removed.startLeaderEpoch(2));
        // A partition that is added back later starts without the epoch that it had before.
        assertEquals(0, removed.withAddedPartitions(Set.of(2)).startLeaderEpoch(2));
        assertEquals(Set.of(0, 1, 2), value.partitions());
    }

    @Test
    public void testRemovingEveryPartitionLeavesAnEmptyValue() {
        InitMapValue value = new InitMapValue(TOPIC, Set.of(0, 1), TIMESTAMP, Map.of(1, 3));

        InitMapValue removed = value.withRemovedPartitions(Set.of(0, 1));

        assertEquals(Set.of(), removed.partitions());
        assertEquals(Map.of(), removed.startLeaderEpochs());
    }

    @Test
    public void testMergedValueTakesTheEpochsThatTheOtherValueRecordsForItsPartitions() {
        InitMapValue value = new InitMapValue(TOPIC, Set.of(0, 1, 2), TIMESTAMP, Map.of(1, 3, 2, 4));
        InitMapValue other = new InitMapValue("other-name", Set.of(2, 3, 4), 999L, Map.of(3, 7));

        InitMapValue merged = value.mergedWith(other);

        assertEquals(Set.of(0, 1, 2, 3, 4), merged.partitions());
        // Partition 2 is held by both: the other value records the epoch 0 for it.
        assertEquals(Map.of(1, 3, 3, 7), merged.startLeaderEpochs());
        assertEquals(TOPIC, merged.name());
        assertEquals(TIMESTAMP, merged.timestamp());
    }

    @Test
    public void testMergedValueKeepsItsOwnEpochsForItsOtherPartitions() {
        InitMapValue value = new InitMapValue(TOPIC, Set.of(0, 1), TIMESTAMP, Map.of(0, 2, 1, 3));
        InitMapValue other = new InitMapValue(TOPIC, Set.of(1), TIMESTAMP, Map.of(1, 6));

        InitMapValue merged = value.mergedWith(other);

        assertEquals(Set.of(0, 1), merged.partitions());
        assertEquals(Map.of(0, 2, 1, 6), merged.startLeaderEpochs());
    }

    @Test
    public void testMergingWithAnEmptyValueChangesNothing() {
        InitMapValue value = new InitMapValue(TOPIC, Set.of(0, 1), TIMESTAMP, Map.of(1, 3));

        assertEquals(value, value.mergedWith(new InitMapValue(TOPIC, Set.of(), TIMESTAMP)));
        assertEquals(value, new InitMapValue(TOPIC, Set.of(), TIMESTAMP).mergedWith(value));
    }
}
