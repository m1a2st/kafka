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
package org.apache.kafka.storage.internals.log;

import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.RecordBatch;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class LogAppendInfoTest {

    /**
     * A sealed partition acknowledges a transaction marker without writing it. The result must describe no
     * messages, and a caller that waits for replication up to {@code lastOffset + 1} must wait for nothing beyond
     * the given offset.
     */
    @ParameterizedTest
    @CsvSource({"0, 0", "1, 0", "100, 40", "500, 500"})
    public void testNothingAppendedDescribesAnEmptyRangeAtTheOffset(long offset, long logStartOffset) {
        LogAppendInfo info = LogAppendInfo.nothingAppended(offset, logStartOffset);

        assertEquals(offset, info.firstOffset());
        assertEquals(offset - 1, info.lastOffset());
        assertEquals(offset, info.lastOffset() + 1, "The offset that replication must reach before the append is acknowledged");
        assertEquals(0, info.numMessages());
        assertEquals(0, info.validBytes());
        assertEquals(logStartOffset, info.logStartOffset());
    }

    @Test
    public void testNothingAppendedCarriesNoRecordAttributes() {
        LogAppendInfo info = LogAppendInfo.nothingAppended(10L, 0L);

        assertEquals(Optional.empty(), info.lastLeaderEpoch());
        assertEquals(RecordBatch.NO_TIMESTAMP, info.maxTimestamp());
        assertEquals(RecordBatch.NO_TIMESTAMP, info.logAppendTime());
        assertEquals(CompressionType.NONE, info.sourceCompression());
        assertEquals(RecordValidationStats.EMPTY, info.recordValidationStats());
        assertEquals(List.of(), info.recordErrors());
        assertEquals(LeaderHwChange.NONE, info.leaderHwChange());
    }

    @Test
    public void testNothingAppendedToAnEmptyLogDescribesNoMessages() {
        // The last offset of an empty range at offset 0 is -1, which must not be counted as a message.
        LogAppendInfo info = LogAppendInfo.nothingAppended(0L, 0L);

        assertEquals(-1L, info.lastOffset());
        assertEquals(0, info.numMessages());
    }
}
