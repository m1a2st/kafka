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
package org.apache.kafka.server.config;

import org.apache.kafka.common.config.TopicConfig;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.NoSuchElementException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ServerTopicConfigSynonymsTest {

    @Test
    void testDrainConfigNames() {
        assertEquals("partition.drain.write.grace.ms", TopicConfig.PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG);
        assertEquals("partition.drain.timeout.ms", TopicConfig.PARTITION_DRAIN_TIMEOUT_MS_CONFIG);
    }

    @ParameterizedTest
    @ValueSource(strings = {"partition.drain.write.grace.ms", "partition.drain.timeout.ms"})
    void testDrainConfigsHaveASameNameBrokerDefault(String topicConfig) {
        List<ConfigSynonym> synonyms = ServerTopicConfigSynonyms.ALL_TOPIC_CONFIG_SYNONYMS.get(topicConfig);

        assertNotNull(synonyms, topicConfig + " must have a broker-level default");
        assertEquals(1, synonyms.size());
        assertEquals(topicConfig, synonyms.get(0).name(), "The broker default has the name of the topic config");
        assertEquals(topicConfig, ServerTopicConfigSynonyms.TOPIC_CONFIG_SYNONYMS.get(topicConfig));
        assertEquals(topicConfig, ServerTopicConfigSynonyms.serverSynonym(topicConfig));
    }

    @ParameterizedTest
    @ValueSource(strings = {"partition.drain.write.grace.ms", "partition.drain.timeout.ms"})
    void testDrainBrokerDefaultsAreUsedWithoutConversion(String topicConfig) {
        ConfigSynonym synonym = ServerTopicConfigSynonyms.ALL_TOPIC_CONFIG_SYNONYMS.get(topicConfig).get(0);

        // Both sides are in milliseconds.
        assertEquals("600000", synonym.converter().apply("600000"));
        assertEquals("0", synonym.converter().apply("0"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"partition.drain.write.grace.ms", "partition.drain.timeout.ms"})
    void testDrainBrokerDefaultsHaveNoLogPrefix(String topicConfig) {
        String brokerConfig = ServerTopicConfigSynonyms.serverSynonym(topicConfig);

        assertFalse(brokerConfig.startsWith(ServerTopicConfigSynonyms.LOG_PREFIX));
        assertFalse(ServerTopicConfigSynonyms.TOPIC_CONFIG_SYNONYMS.containsValue("log." + topicConfig));
    }

    @ParameterizedTest
    @ValueSource(strings = {"partition.drain.confirmation.interval.ms", "partition.drain.check.interval.ms"})
    void testConfigsThatAreNotTopicConfigsHaveNoSynonym(String name) {
        // The check interval is a controller configuration only, and the confirmation interval is fixed.
        assertFalse(ServerTopicConfigSynonyms.ALL_TOPIC_CONFIG_SYNONYMS.containsKey(name));
        assertThrows(NoSuchElementException.class, () -> ServerTopicConfigSynonyms.serverSynonym(name));
    }

    @Test
    void testEveryTopicConfigHasAtLeastOneSynonym() {
        ServerTopicConfigSynonyms.ALL_TOPIC_CONFIG_SYNONYMS.forEach((topicConfig, synonyms) -> {
            assertFalse(synonyms.isEmpty(), topicConfig);
            assertEquals(synonyms.get(0).name(), ServerTopicConfigSynonyms.TOPIC_CONFIG_SYNONYMS.get(topicConfig));
        });
        assertEquals(ServerTopicConfigSynonyms.ALL_TOPIC_CONFIG_SYNONYMS.keySet(),
            ServerTopicConfigSynonyms.TOPIC_CONFIG_SYNONYMS.keySet());
    }

    @Test
    void testExistingSynonymsAreUnchanged() {
        assertEquals("log.cleanup.policy", ServerTopicConfigSynonyms.serverSynonym(TopicConfig.CLEANUP_POLICY_CONFIG));
        assertEquals("min.insync.replicas", ServerTopicConfigSynonyms.serverSynonym(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG));
        assertEquals("log.retention.ms", ServerTopicConfigSynonyms.serverSynonym(TopicConfig.RETENTION_MS_CONFIG));
        assertTrue(ServerTopicConfigSynonyms.ALL_TOPIC_CONFIG_SYNONYMS.get(TopicConfig.RETENTION_MS_CONFIG).size() > 1);
    }
}
