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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.apache.kafka.server.common.MetadataVersion.IBP_4_5_IV1;
import static org.apache.kafka.server.common.MetadataVersion.IBP_4_5_IV2;
import static org.apache.kafka.server.common.MetadataVersion.LATEST_PRODUCTION;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests of the metadata version that gates partition deletion.
 */
class MetadataVersionDeletePartitionsTest {

    @Test
    void testGatingVersion() {
        assertEquals(36, IBP_4_5_IV2.featureLevel());
        assertEquals("4.5-IV2", IBP_4_5_IV2.version());
        assertEquals("4.5", IBP_4_5_IV2.shortVersion());
        assertEquals(IBP_4_5_IV2, MetadataVersion.fromFeatureLevel((short) 36));
        assertEquals(IBP_4_5_IV1.featureLevel() + 1, IBP_4_5_IV2.featureLevel());
    }

    @Test
    void testGatingVersionChangesTheMetadataFormat() {
        // Two new record types and new versions of TopicRecord and PartitionRecord.
        assertTrue(IBP_4_5_IV2.didMetadataChange());
        assertTrue(MetadataVersion.checkIfMetadataChanged(IBP_4_5_IV2, IBP_4_5_IV1),
            "A downgrade across the gating version loses drain state and must be detected");
        assertTrue(MetadataVersion.checkIfMetadataChanged(IBP_4_5_IV1, IBP_4_5_IV2));
        assertFalse(MetadataVersion.checkIfMetadataChanged(IBP_4_5_IV2, IBP_4_5_IV2));
    }

    @Test
    void testGatingVersionIsNotAProductionVersionYet() {
        assertFalse(IBP_4_5_IV2.isProduction());
        assertTrue(IBP_4_5_IV2.isAtLeast(LATEST_PRODUCTION));
        assertTrue(LATEST_PRODUCTION.isLessThan(IBP_4_5_IV2));
        assertFalse(LATEST_PRODUCTION.isDeletePartitionsSupported(),
            "Partition deletion must not be enabled by the default production metadata version");
        assertFalse(MetadataVersion.latestProduction().isDeletePartitionsSupported());
        assertTrue(MetadataVersion.latestTesting().isDeletePartitionsSupported());
    }

    @Test
    void testGatingVersionNeedsUnstableFeatureVersions() {
        assertEquals(IBP_4_5_IV2, MetadataVersion.fromVersionString("4.5-IV2", true));
        assertThrows(IllegalArgumentException.class, () -> MetadataVersion.fromVersionString("4.5-IV2", false));
    }

    @ParameterizedTest
    @EnumSource(MetadataVersion.class)
    void testIsDeletePartitionsSupported(MetadataVersion metadataVersion) {
        assertEquals(metadataVersion.isAtLeast(IBP_4_5_IV2), metadataVersion.isDeletePartitionsSupported());
        assertEquals(metadataVersion.featureLevel() >= 36, metadataVersion.isDeletePartitionsSupported());
    }

    @Test
    void testSupportStartsExactlyAtTheGatingVersion() {
        assertFalse(IBP_4_5_IV1.isDeletePartitionsSupported());
        assertTrue(IBP_4_5_IV2.isDeletePartitionsSupported());
        assertFalse(MetadataVersion.MINIMUM_VERSION.isDeletePartitionsSupported());
    }

    @ParameterizedTest
    @EnumSource(MetadataVersion.class)
    void testTopicRecordVersion(MetadataVersion metadataVersion) {
        // Version 1 adds the list of removed partitions.
        assertEquals(metadataVersion.isDeletePartitionsSupported() ? 1 : 0, metadataVersion.topicRecordVersion());
    }

    @ParameterizedTest
    @EnumSource(MetadataVersion.class)
    void testPartitionRecordVersion(MetadataVersion metadataVersion) {
        short expected;
        if (metadataVersion.isDeletePartitionsSupported()) {
            // Version 3 adds the start leader epoch and the start offset of a recreated partition.
            expected = 3;
        } else if (metadataVersion.isElrSupported()) {
            expected = 2;
        } else if (metadataVersion.isDirectoryAssignmentSupported()) {
            expected = 1;
        } else {
            expected = 0;
        }
        assertEquals(expected, metadataVersion.partitionRecordVersion());
    }

    @Test
    void testRecordVersionsAtTheBoundary() {
        assertEquals(0, IBP_4_5_IV1.topicRecordVersion());
        assertEquals(2, IBP_4_5_IV1.partitionRecordVersion());
        assertEquals(1, IBP_4_5_IV2.topicRecordVersion());
        assertEquals(3, IBP_4_5_IV2.partitionRecordVersion());
    }

    @ParameterizedTest
    @EnumSource(MetadataVersion.class)
    void testRecordVersionsNeverDecreaseWithTheMetadataVersion(MetadataVersion metadataVersion) {
        if (metadataVersion.ordinal() == 0)
            return;
        MetadataVersion previous = MetadataVersion.VERSIONS[metadataVersion.ordinal() - 1];
        assertTrue(previous.topicRecordVersion() <= metadataVersion.topicRecordVersion());
        assertTrue(previous.partitionRecordVersion() <= metadataVersion.partitionRecordVersion());
    }

    @ParameterizedTest
    @EnumSource(MetadataVersion.class)
    void testPartitionDeletionImpliesTheEarlierFeatures(MetadataVersion metadataVersion) {
        if (metadataVersion.isDeletePartitionsSupported()) {
            assertTrue(metadataVersion.isElrSupported());
            assertTrue(metadataVersion.isDirectoryAssignmentSupported());
        }
    }
}
