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
package org.apache.kafka.coordinator.group;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RemovePartitionRecord;
import org.apache.kafka.common.metadata.RemoveTopicRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataDelta;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataDelta;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.MetadataProvenance;

import java.util.List;

/**
 * Test helper that applies the metadata records of partition removal to an image: the removal of a partition at
 * its final offset, the creation of a removed ID again, and the drain that precedes a removal.
 */
public final class PartitionChanges {
    private final MetadataDelta delta;

    private PartitionChanges(MetadataImage image) {
        this.delta = new MetadataDelta.Builder().setImage(image).build();
    }

    /**
     * @return The changes to apply on top of the image.
     */
    public static PartitionChanges on(MetadataImage image) {
        return new PartitionChanges(image);
    }

    /**
     * Removes the partition. The topic then lists the ID as removed with the final offset.
     */
    public PartitionChanges remove(Uuid topicId, int partitionId, long finalOffset) {
        delta.replay(new RemovePartitionRecord()
            .setTopicId(topicId)
            .setPartitionId(partitionId)
            .setFinalOffset(finalOffset));
        return this;
    }

    /**
     * Creates a partition ID again that was removed before. The partition continues after the removed data: its
     * leader epochs start at {@code startLeaderEpoch} and its log starts at {@code startOffset}.
     */
    public PartitionChanges recreate(Uuid topicId, int partitionId, int startLeaderEpoch, long startOffset) {
        delta.replay(new PartitionRecord()
            .setTopicId(topicId)
            .setPartitionId(partitionId)
            .setReplicas(List.of(partitionId % 4, (partitionId + 1) % 4))
            .setLeaderEpoch(startLeaderEpoch)
            .setStartLeaderEpoch(startLeaderEpoch)
            .setStartOffset(startOffset));
        return this;
    }

    /**
     * Creates a partition ID that the topic never had.
     */
    public PartitionChanges create(Uuid topicId, int partitionId) {
        delta.replay(new PartitionRecord()
            .setTopicId(topicId)
            .setPartitionId(partitionId)
            .setReplicas(List.of(partitionId % 4, (partitionId + 1) % 4)));
        return this;
    }

    /**
     * Starts draining the partition with its writes fenced. The partition is retained.
     */
    public PartitionChanges drain(Uuid topicId, int partitionId) {
        delta.replay(new PartitionDrainingRecord()
            .setTopicId(topicId)
            .setPartitionId(partitionId)
            .setWriteFenceMs(500L)
            .setDeadlineMs(1000L)
            .setWritesFenced(true));
        return this;
    }

    /**
     * Cancels the drain of the partition.
     */
    public PartitionChanges reopen(Uuid topicId, int partitionId) {
        delta.replay(new PartitionDrainingRecord()
            .setTopicId(topicId)
            .setPartitionId(partitionId)
            .setWriteFenceMs(-1L)
            .setDeadlineMs(-1L));
        return this;
    }

    /**
     * Deletes the topic.
     */
    public PartitionChanges deleteTopic(Uuid topicId) {
        delta.replay(new RemoveTopicRecord().setTopicId(topicId));
        return this;
    }

    /**
     * Creates a topic with the given partition count.
     */
    public PartitionChanges createTopic(Uuid topicId, String name, int numPartitions) {
        delta.replay(new TopicRecord().setTopicId(topicId).setName(name));
        for (int partitionId = 0; partitionId < numPartitions; partitionId++) {
            create(topicId, partitionId);
        }
        return this;
    }

    public MetadataDelta delta() {
        return delta;
    }

    public MetadataImage image() {
        return image(1L);
    }

    public MetadataImage image(long version) {
        return delta.apply(new MetadataProvenance(version, 0, 0L, true));
    }

    public CoordinatorMetadataDelta coordinatorDelta() {
        return new KRaftCoordinatorMetadataDelta(delta);
    }

    public CoordinatorMetadataImage coordinatorImage() {
        return new KRaftCoordinatorMetadataImage(image());
    }
}
