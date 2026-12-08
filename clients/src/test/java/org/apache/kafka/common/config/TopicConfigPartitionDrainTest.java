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
package org.apache.kafka.common.config;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TopicConfigPartitionDrainTest {

    @Test
    void testWriteGracePeriod() {
        assertEquals("partition.drain.write.grace.ms", TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG);
        // Ten minutes: twice the default metadata.max.age.ms of a producer.
        assertEquals(600000L, TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_DEFAULT);
        assertTrue(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_DOC.contains("still accept writes"));
        assertTrue(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_DOC.contains("metadata.max.age.ms"));
        assertTrue(TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_DOC.contains("A value of 0 rejects writes as soon as the drain is accepted"));
    }

    @Test
    void testDrainInterval() {
        assertEquals("partition.drain.timeout.ms", TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG);
        // One hour.
        assertEquals(3600000L, TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_DEFAULT);
        assertTrue(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_DOC.contains("after the writes of draining tail partitions are fenced"));
        assertTrue(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_DOC.contains("does not bypass transaction safety"));
    }

    @Test
    void testDrainIntervalDefaultIsLongerThanTheGracePeriod() {
        assertTrue(TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_DEFAULT > TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_DEFAULT);
    }

    @Test
    void testOnlyTheTwoDrainTopicConfigsExist() throws Exception {
        Set<String> drainConfigs = new HashSet<>();
        for (Field field : TopicConfig.class.getFields()) {
            if (field.getName().endsWith("_CONFIG") && field.getType() == String.class) {
                String value = (String) field.get(null);
                if (value.startsWith("partition.drain."))
                    drainConfigs.add(value);
            }
        }

        // The confirmation interval is fixed and the check interval is a controller configuration.
        assertEquals(Set.of("partition.drain.write.grace.ms", "partition.drain.timeout.ms"), drainConfigs);
        assertFalse(drainConfigs.contains("partition.drain.confirmation.interval.ms"));
    }
}
