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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Constructor;
import java.lang.reflect.Modifier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PartitionsToDeleteTest {

    @Test
    void testDecreaseToKeepsTheGivenCount() {
        PartitionsToDelete partitions = PartitionsToDelete.decreaseTo(7);

        // The argument is the number of partitions that the topic keeps, not the number to delete.
        assertEquals(7, partitions.totalCount());
    }

    @Test
    void testAllowCompactedDefaultsToFalse() {
        assertFalse(PartitionsToDelete.decreaseTo(1).allowCompacted());
    }

    @Test
    void testAllowCompactedCanBeSetAndCleared() {
        PartitionsToDelete partitions = PartitionsToDelete.decreaseTo(3);

        assertSame(partitions, partitions.allowCompacted(true), "The setter must return the same object for chaining");
        assertTrue(partitions.allowCompacted());
        assertSame(partitions, partitions.allowCompacted(false));
        assertFalse(partitions.allowCompacted());
        assertEquals(3, partitions.totalCount(), "Setting the flag must not change the count");
    }

    @ParameterizedTest
    @ValueSource(ints = {Integer.MIN_VALUE, -1, 0, 1, 2, 1000, Integer.MAX_VALUE})
    void testCountIsNotValidatedOnTheClient(int totalCount) {
        // The controller compares the count with the topic and answers INVALID_PARTITIONS; the client
        // cannot know the partition count, so it passes every value on, as NewPartitions.increaseTo does.
        assertEquals(totalCount, PartitionsToDelete.decreaseTo(totalCount).totalCount());
    }

    @Test
    void testEveryCallCreatesAnIndependentObject() {
        PartitionsToDelete first = PartitionsToDelete.decreaseTo(2);
        PartitionsToDelete second = PartitionsToDelete.decreaseTo(2);

        first.allowCompacted(true);

        assertNotSame(first, second);
        assertFalse(second.allowCompacted());
    }

    @Test
    void testStringNamesCountAndFlag() {
        assertEquals("(totalCount=7, allowCompacted=false)", PartitionsToDelete.decreaseTo(7).toString());
        assertEquals("(totalCount=1, allowCompacted=true)", PartitionsToDelete.decreaseTo(1).allowCompacted(true).toString());
    }

    @Test
    void testInstancesAreOnlyCreatedThroughDecreaseTo() {
        for (Constructor<?> constructor : PartitionsToDelete.class.getDeclaredConstructors())
            assertTrue(Modifier.isPrivate(constructor.getModifiers()), constructor + " must be private");
    }

    @Test
    void testMirrorsNewPartitions() {
        // decreaseTo(n) and increaseTo(n) name the same thing: the number of active partitions afterwards.
        assertEquals(NewPartitions.increaseTo(5).totalCount(), PartitionsToDelete.decreaseTo(5).totalCount());
    }
}
