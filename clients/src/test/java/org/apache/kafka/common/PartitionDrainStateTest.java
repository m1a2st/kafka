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
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

class PartitionDrainStateTest {

    @Test
    void testValuesAreTheOnesOfTheKip() {
        assertEquals(List.of("NOT_DRAINING", "WRITE_GRACE", "WRITES_FENCED", "CONFIRMED", "SEALED",
            "READY_FOR_REMOVAL", "UNKNOWN"), names());
    }

    @ParameterizedTest
    @CsvSource({
        "0, NOT_DRAINING",
        "1, WRITE_GRACE",
        "2, WRITES_FENCED",
        "3, CONFIRMED",
        "4, SEALED",
        "5, READY_FOR_REMOVAL"
    })
    void testFromIdMapsTheValuesOfTheDrainStateField(byte id, PartitionDrainState expected) {
        assertEquals(expected, PartitionDrainState.fromId(id));
    }

    @Test
    void testFromIdMapsEveryOtherValueToUnknown() {
        Set<PartitionDrainState> reported = EnumSet.noneOf(PartitionDrainState.class);
        for (int id = Byte.MIN_VALUE; id <= Byte.MAX_VALUE; id++) {
            PartitionDrainState state = PartitionDrainState.fromId((byte) id);
            if (id >= 0 && id <= 5) {
                reported.add(state);
            } else {
                assertEquals(PartitionDrainState.UNKNOWN, state, "id " + id);
            }
        }
        // The six protocol values are distinct states, and UNKNOWN has no value of its own on the wire.
        assertEquals(EnumSet.complementOf(EnumSet.of(PartitionDrainState.UNKNOWN)), reported);
    }

    @Test
    void testProtocolValuesFollowTheOrderOfTheLifecycle() {
        // DescribeTopicPartitions v1 numbers the steps 0 to 5 in the order in which a drain passes through them.
        PartitionDrainState[] lifecycle = {
            PartitionDrainState.NOT_DRAINING,
            PartitionDrainState.WRITE_GRACE,
            PartitionDrainState.WRITES_FENCED,
            PartitionDrainState.CONFIRMED,
            PartitionDrainState.SEALED,
            PartitionDrainState.READY_FOR_REMOVAL
        };
        for (byte id = 0; id < lifecycle.length; id++)
            assertEquals(lifecycle[id], PartitionDrainState.fromId(id));
    }

    @Test
    void testValueOfAcceptsEveryName() {
        for (PartitionDrainState state : PartitionDrainState.values())
            assertEquals(state, PartitionDrainState.valueOf(state.name()));
    }

    private static List<String> names() {
        String[] names = new String[PartitionDrainState.values().length];
        for (int i = 0; i < names.length; i++)
            names[i] = PartitionDrainState.values()[i].name();
        return Arrays.asList(names);
    }
}
