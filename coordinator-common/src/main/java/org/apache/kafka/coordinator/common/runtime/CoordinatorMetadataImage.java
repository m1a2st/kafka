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
package org.apache.kafka.coordinator.common.runtime;

import org.apache.kafka.common.Uuid;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

/**
 * Provides metadata to Coordinators (GroupCoordinator, ShareCoordinator, etc) such as topics, partitions, and their configurations.
 * Implementations should be thread-safe and immutable.
 */
public interface CoordinatorMetadataImage {
    CoordinatorMetadataImage EMPTY = emptyImage();

    Set<Uuid> topicIds();

    Set<String> topicNames();

    Optional<TopicMetadata> topicMetadata(String topicName);

    Optional<TopicMetadata> topicMetadata(Uuid topicId);

    /**
     * @return The id of the topic, or null if the topic does not exist.
     */
    Uuid topicId(String topicName);

    /**
     * @return The name of the topic, or null if the topic does not exist.
     */
    String topicName(Uuid topicId);

    CoordinatorMetadataDelta emptyDelta();

    long version();

    boolean isEmpty();

    /**
     * Metadata about a particular topic
     */
    interface TopicMetadata {
        String name();

        Uuid id();

        int partitionCount();

        List<String> partitionRacks(int partitionId);

        /** Whether this ID was removed from the topic and has not been created again. */
        default boolean isPartitionDeleted(int partitionId) {
            return false;
        }

        /**
         * The offset at which a removed partition ended, or empty if the ID is not listed as removed. An ID
         * that is created again starts at this offset, so a committed offset equal to it is the position of
         * a group that has read the removed partition to its end.
         */
        default OptionalLong removedPartitionFinalOffset(int partitionId) {
            return OptionalLong.empty();
        }

        /**
         * The first leader epoch of this partition since its ID was last created. It is zero unless the ID
         * was created again after removal, in which case it is above every leader epoch of the removed
         * partition: state recorded under a lower epoch belongs to data that no longer exists.
         */
        default int partitionStartLeaderEpoch(int partitionId) {
            return 0;
        }
    }

    private static CoordinatorMetadataImage emptyImage() {

        return new CoordinatorMetadataImage() {
            @Override
            public Set<Uuid> topicIds() {
                return Set.of();
            }

            @Override
            public Set<String> topicNames() {
                return Set.of();
            }

            @Override
            public Optional<TopicMetadata> topicMetadata(String topicName) {
                return Optional.empty();
            }

            @Override
            public Optional<TopicMetadata> topicMetadata(Uuid topicId) {
                return Optional.empty();
            }

            @Override
            public Uuid topicId(String topicName) {
                return null;
            }

            @Override
            public String topicName(Uuid topicId) {
                return null;
            }

            @Override
            public CoordinatorMetadataDelta emptyDelta() {
                return CoordinatorMetadataDelta.EMPTY;
            }

            @Override
            public long version() {
                return 0L;
            }

            @Override
            public boolean isEmpty() {
                return true;
            }
        };
    }

}
