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
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.MessageUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RemovedPartitionTest {
    @ParameterizedTest
    @CsvSource({"0, 0, 1", "100, 4, 5", "9223372036854775807, 41, 42", "5, 2147483646, 2147483647"})
    public void testRecreatedPartitionStartsOneLeaderEpochAboveTheRemovedOne(long finalOffset, int finalLeaderEpoch, int expectedStart) {
        RemovedPartition removed = new RemovedPartition(finalOffset, finalLeaderEpoch);
        assertEquals(finalOffset, removed.finalOffset());
        assertEquals(finalLeaderEpoch, removed.finalLeaderEpoch());
        assertEquals(expectedStart, removed.nextStartLeaderEpoch());
        assertTrue(removed.nextStartLeaderEpoch() > removed.finalLeaderEpoch());
    }

    @ParameterizedTest
    @ValueSource(longs = {-1L, -2L, Long.MIN_VALUE})
    public void testNegativeFinalOffsetIsRejected(long finalOffset) {
        assertThrows(IllegalArgumentException.class, () -> new RemovedPartition(finalOffset, 0));
    }

    @Test
    public void testAnEmptyPartitionEndsAtOffsetZero() {
        RemovedPartition removed = new RemovedPartition(0L, 0);
        assertEquals(0L, removed.finalOffset());
        assertEquals(1, removed.nextStartLeaderEpoch());
    }

    @Test
    public void testEquality() {
        assertEquals(new RemovedPartition(10L, 3), new RemovedPartition(10L, 3));
        assertEquals(new RemovedPartition(10L, 3).hashCode(), new RemovedPartition(10L, 3).hashCode());
        assertNotEquals(new RemovedPartition(10L, 3), new RemovedPartition(11L, 3));
        assertNotEquals(new RemovedPartition(10L, 3), new RemovedPartition(10L, 4));
    }

    @Test
    public void testTopicRecordCarriesTheEntryInVersionOne() {
        TopicRecord record = new TopicRecord().setName("foo").setTopicId(Uuid.fromString("dB5kTnD0QDGXM1r_xVqR5g"));
        record.removedPartitions().add(new TopicRecord.RemovedPartition().setPartitionId(4).setFinalOffset(123L).setFinalLeaderEpoch(6));
        record.removedPartitions().add(new TopicRecord.RemovedPartition().setPartitionId(3).setFinalOffset(0L).setFinalLeaderEpoch(0));
        TopicRecord parsed = new TopicRecord(
            new ByteBufferAccessor(MessageUtil.toByteBufferAccessor(record, (short) 1).buffer()), (short) 1);
        assertEquals(record, parsed);
        assertEquals(2, parsed.removedPartitions().size());
        assertEquals(new RemovedPartition(123L, 6), new RemovedPartition(
            parsed.removedPartitions().get(0).finalOffset(), parsed.removedPartitions().get(0).finalLeaderEpoch()));
    }

    @Test
    public void testTopicRecordWithoutRemovedPartitionsIsTheSameInBothVersions() {
        TopicRecord record = new TopicRecord().setName("foo").setTopicId(Uuid.fromString("dB5kTnD0QDGXM1r_xVqR5g"));
        byte[] versionZero = MessageUtil.toByteBufferAccessor(record, (short) 0).buffer().array();
        byte[] versionOne = MessageUtil.toByteBufferAccessor(record, (short) 1).buffer().array();
        // The field is tagged, so a topic from which nothing was removed is no larger than before.
        assertEquals(versionZero.length, versionOne.length);
        TopicRecord parsed = new TopicRecord(
            new ByteBufferAccessor(MessageUtil.toByteBufferAccessor(record, (short) 1).buffer()), (short) 0);
        assertEquals(record, parsed);
        assertTrue(parsed.removedPartitions().isEmpty());
    }

    @Test
    public void testTopicRecordVersionZeroCannotCarryRemovedPartitions() {
        TopicRecord record = new TopicRecord().setName("foo").setTopicId(Uuid.fromString("dB5kTnD0QDGXM1r_xVqR5g"));
        record.removedPartitions().add(new TopicRecord.RemovedPartition().setPartitionId(4).setFinalOffset(123L).setFinalLeaderEpoch(6));
        assertThrows(RuntimeException.class, () -> MessageUtil.toByteBufferAccessor(record, (short) 0));
    }
}
