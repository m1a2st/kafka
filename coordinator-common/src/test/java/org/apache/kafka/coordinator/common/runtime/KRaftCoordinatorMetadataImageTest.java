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
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RemovePartitionRecord;
import org.apache.kafka.common.metadata.RemoveTopicRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.MetadataProvenance;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.OptionalLong;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class KRaftCoordinatorMetadataImageTest {

    @Test
    public void testKRaftCoordinatorMetadataImage() {
        Uuid topicId = Uuid.randomUuid();
        String topicName = "test-topic";
        int partitionCount = 2;
        Uuid topicId2 = Uuid.randomUuid();
        String topicName2 = "test-topic2";
        int partitionCount2 = 4;
        Uuid noPartitionTopicId = Uuid.randomUuid();
        String noPartitionTopic = "no-partition-topic";
        long imageVersion = 123L;

        MetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(topicId, topicName, partitionCount)
            .addTopic(topicId2, topicName2, partitionCount2)
            .addTopic(noPartitionTopicId, noPartitionTopic, 0)
            .addRacks()
            .build(imageVersion);

        KRaftCoordinatorMetadataImage image = new KRaftCoordinatorMetadataImage(metadataImage);

        assertEquals(Set.of(topicName, topicName2, noPartitionTopic), image.topicNames());
        assertEquals(Set.of(topicId, topicId2, noPartitionTopicId), image.topicIds());

        image.topicMetadata(topicName).ifPresentOrElse(
            topicMetadata -> {
                assertEquals(topicName, topicMetadata.name());
                assertEquals(topicId, topicMetadata.id());
                assertEquals(partitionCount, topicMetadata.partitionCount());
                List<String> racks0 = topicMetadata.partitionRacks(0);
                List<String> racks1 = topicMetadata.partitionRacks(1);
                assertEquals(2, racks0.size());
                assertEquals(2, racks1.size());
                assertEquals("rack0", racks0.get(0));
                assertEquals("rack1", racks0.get(1));
                assertEquals("rack1", racks1.get(0));
                assertEquals("rack2", racks1.get(1));
            },
            () -> fail("Expected topic metadata for " + topicName)
        );

        image.topicMetadata(topicName2).ifPresentOrElse(
            topicMetadata -> {
                assertEquals(topicName2, topicMetadata.name());
                assertEquals(topicId2, topicMetadata.id());
                assertEquals(partitionCount2, topicMetadata.partitionCount());
                List<String> racks0 = topicMetadata.partitionRacks(0);
                List<String> racks1 = topicMetadata.partitionRacks(1);
                assertEquals(2, racks0.size());
                assertEquals(2, racks1.size());
                assertEquals("rack0", racks0.get(0));
                assertEquals("rack1", racks0.get(1));
                assertEquals("rack1", racks1.get(0));
                assertEquals("rack2", racks1.get(1));
            },
            () -> fail("Expected topic metadata for " + topicName)
        );

        image.topicMetadata(noPartitionTopic).ifPresentOrElse(
            topicMetadata -> {
                assertEquals(noPartitionTopic, topicMetadata.name());
                assertEquals(noPartitionTopicId, topicMetadata.id());
                assertEquals(0, topicMetadata.partitionCount());
                List<String> racks = topicMetadata.partitionRacks(0);
                assertEquals(0, racks.size());
            },
            () -> fail("Expected topic metadata for " + topicName)
        );

        assertNotNull(image.emptyDelta());

        assertEquals(metadataImage.offset(), image.version());
        assertEquals(imageVersion, image.version());

        assertFalse(image.isEmpty());
    }

    @Test
    public void testEqualsAndHashcode() {
        Uuid topicId = Uuid.randomUuid();
        String topicName = "test-topic";
        int partitionCount = 2;
        Uuid topicId2 = Uuid.randomUuid();
        String topicName2 = "test-topic2";
        int partitionCount2 = 4;
        long imageVersion = 123L;

        MetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(topicId, topicName, partitionCount)
            .addRacks()
            .build(imageVersion);

        KRaftCoordinatorMetadataImage coordinatorMetadataImage = new KRaftCoordinatorMetadataImage(metadataImage);
        KRaftCoordinatorMetadataImage coordinatorMetadataImageCopy = new KRaftCoordinatorMetadataImage(metadataImage);

        MetadataImage metadataImage2 = new MetadataImageBuilder()
            .addTopic(topicId2, topicName2, partitionCount2)
            .addRacks()
            .build(imageVersion);

        KRaftCoordinatorMetadataImage coordinatorMetadataImage2 = new KRaftCoordinatorMetadataImage(metadataImage2);

        assertEquals(coordinatorMetadataImage, coordinatorMetadataImageCopy);
        assertNotEquals(coordinatorMetadataImage, coordinatorMetadataImage2);

        assertEquals(coordinatorMetadataImage.hashCode(), coordinatorMetadataImageCopy.hashCode());
        assertNotEquals(coordinatorMetadataImage.hashCode(), coordinatorMetadataImage2.hashCode());
    }

    @Test
    public void testTopicIdAndTopicName() {
        Uuid topicId = Uuid.randomUuid();
        String topicName = "test-topic";
        Uuid noPartitionTopicId = Uuid.randomUuid();
        String noPartitionTopic = "no-partition-topic";

        KRaftCoordinatorMetadataImage image = new KRaftCoordinatorMetadataImage(new MetadataImageBuilder()
            .addTopic(topicId, topicName, 2)
            .addTopic(noPartitionTopicId, noPartitionTopic, 0)
            .build());

        assertEquals(topicId, image.topicId(topicName));
        assertEquals(topicName, image.topicName(topicId));
        assertEquals(noPartitionTopicId, image.topicId(noPartitionTopic));
        assertEquals(noPartitionTopic, image.topicName(noPartitionTopicId));

        assertNull(image.topicId("unknown-topic"));
        assertNull(image.topicName(Uuid.randomUuid()));
    }

    @Test
    public void testTopicIdAndTopicNameOfEmptyImage() {
        assertNull(CoordinatorMetadataImage.EMPTY.topicId("test-topic"));
        assertNull(CoordinatorMetadataImage.EMPTY.topicName(Uuid.randomUuid()));
    }

    @Test
    public void testDeletedPartitionDiffersFromNeverAllocatedPartition() {
        Uuid topicId = Uuid.randomUuid();
        MetadataImage image = new MetadataImageBuilder().addTopic(topicId, "foo", 3).build();
        MetadataDelta delta = new MetadataDelta.Builder().setImage(image).build();
        delta.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(2).setFinalOffset(40L));
        CoordinatorMetadataImage metadata = new KRaftCoordinatorMetadataImage(delta.apply(MetadataProvenance.EMPTY));
        CoordinatorMetadataImage.TopicMetadata topic = metadata.topicMetadata(topicId).orElseThrow();
        assertTrue(topic.isPartitionDeleted(2));
        assertFalse(topic.isPartitionDeleted(0));
        assertFalse(topic.isPartitionDeleted(3));
        assertFalse(topic.isPartitionDeleted(-1));
        assertEquals(OptionalLong.of(40L), topic.removedPartitionFinalOffset(2));
        assertEquals(OptionalLong.empty(), topic.removedPartitionFinalOffset(0));
        assertEquals(OptionalLong.empty(), topic.removedPartitionFinalOffset(3));
        assertEquals(OptionalLong.empty(), topic.removedPartitionFinalOffset(-1));
    }

    @Test
    public void testEachRemovedPartitionHasItsOwnFinalOffset() {
        Uuid topicId = Uuid.randomUuid();
        MetadataImage image = new MetadataImageBuilder().addTopic(topicId, "foo", 5).build();
        MetadataDelta delta = new MetadataDelta.Builder().setImage(image).build();
        // Removal proceeds from the highest ID down.
        delta.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(4).setFinalOffset(Long.MAX_VALUE));
        delta.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(3).setFinalOffset(0L));
        delta.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(2).setFinalOffset(17L));
        CoordinatorMetadataImage.TopicMetadata topic = new KRaftCoordinatorMetadataImage(delta.apply(MetadataProvenance.EMPTY))
            .topicMetadata("foo").orElseThrow();

        assertEquals(2, topic.partitionCount());
        assertEquals(OptionalLong.of(Long.MAX_VALUE), topic.removedPartitionFinalOffset(4));
        // A partition that never held a record ends at offset 0, which is not the same as not being removed.
        assertEquals(OptionalLong.of(0L), topic.removedPartitionFinalOffset(3));
        assertEquals(OptionalLong.of(17L), topic.removedPartitionFinalOffset(2));
        assertEquals(OptionalLong.empty(), topic.removedPartitionFinalOffset(1));
        assertEquals(OptionalLong.empty(), topic.removedPartitionFinalOffset(5));
        for (int partitionId = 2; partitionId <= 4; partitionId++) {
            assertTrue(topic.isPartitionDeleted(partitionId));
            // A removed partition has no registration and therefore no start leader epoch of its own.
            assertEquals(0, topic.partitionStartLeaderEpoch(partitionId));
        }
    }

    @Test
    public void testRemovedPartitionsOfSeveralTopicsAreSeparate() {
        Uuid fooId = Uuid.randomUuid();
        Uuid barId = Uuid.randomUuid();
        MetadataImage image = new MetadataImageBuilder().addTopic(fooId, "foo", 3).addTopic(barId, "bar", 3).build();
        MetadataDelta delta = new MetadataDelta.Builder().setImage(image).build();
        delta.replay(new RemovePartitionRecord().setTopicId(fooId).setPartitionId(2).setFinalOffset(40L));
        CoordinatorMetadataImage metadata = new KRaftCoordinatorMetadataImage(delta.apply(MetadataProvenance.EMPTY));

        assertTrue(metadata.topicMetadata(fooId).orElseThrow().isPartitionDeleted(2));
        assertFalse(metadata.topicMetadata(barId).orElseThrow().isPartitionDeleted(2));
        assertEquals(OptionalLong.empty(), metadata.topicMetadata(barId).orElseThrow().removedPartitionFinalOffset(2));
        assertEquals(2, metadata.topicMetadata(fooId).orElseThrow().partitionCount());
        assertEquals(3, metadata.topicMetadata(barId).orElseThrow().partitionCount());
    }

    @Test
    public void testLookupByNameAndByIdDescribeTheSameRemovedPartitions() {
        Uuid topicId = Uuid.randomUuid();
        MetadataImage image = new MetadataImageBuilder().addTopic(topicId, "foo", 3).build();
        MetadataDelta delta = new MetadataDelta.Builder().setImage(image).build();
        delta.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(2).setFinalOffset(40L));
        CoordinatorMetadataImage metadata = new KRaftCoordinatorMetadataImage(delta.apply(MetadataProvenance.EMPTY));

        for (CoordinatorMetadataImage.TopicMetadata topic : List.of(
                metadata.topicMetadata(topicId).orElseThrow(), metadata.topicMetadata("foo").orElseThrow())) {
            assertTrue(topic.isPartitionDeleted(2));
            assertEquals(OptionalLong.of(40L), topic.removedPartitionFinalOffset(2));
            assertEquals(2, topic.partitionCount());
        }
    }

    @Test
    public void testRemovedPartitionsOfATopicRecord() {
        // A topic is described from scratch, as when a snapshot is loaded: its record lists the removed IDs.
        Uuid topicId = Uuid.randomUuid();
        MetadataDelta delta = new MetadataDelta.Builder().setImage(MetadataImage.EMPTY).build();
        delta.replay(new TopicRecord().setTopicId(topicId).setName("foo").setRemovedPartitions(List.of(
            new TopicRecord.RemovedPartition().setPartitionId(2).setFinalOffset(40L).setFinalLeaderEpoch(3),
            new TopicRecord.RemovedPartition().setPartitionId(3).setFinalOffset(7L).setFinalLeaderEpoch(1))));
        delta.replay(new PartitionRecord().setTopicId(topicId).setPartitionId(0).setReplicas(List.of(0, 1)));
        delta.replay(new PartitionRecord().setTopicId(topicId).setPartitionId(1).setReplicas(List.of(1, 2)));
        CoordinatorMetadataImage.TopicMetadata topic = new KRaftCoordinatorMetadataImage(delta.apply(MetadataProvenance.EMPTY))
            .topicMetadata(topicId).orElseThrow();

        assertEquals(2, topic.partitionCount());
        assertEquals(OptionalLong.of(40L), topic.removedPartitionFinalOffset(2));
        assertEquals(OptionalLong.of(7L), topic.removedPartitionFinalOffset(3));
        assertTrue(topic.isPartitionDeleted(2));
        assertTrue(topic.isPartitionDeleted(3));
        assertFalse(topic.isPartitionDeleted(1));
        assertFalse(topic.isPartitionDeleted(4));
    }

    @Test
    public void testRecreatedPartitionExposesItsStartLeaderEpoch() {
        Uuid topicId = Uuid.randomUuid();
        MetadataImage image = new MetadataImageBuilder().addTopic(topicId, "foo", 3).build();
        MetadataDelta delta = new MetadataDelta.Builder().setImage(image).build();
        delta.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(2).setFinalOffset(40L));
        delta.replay(new PartitionRecord().setTopicId(topicId).setPartitionId(2).setReplicas(List.of(2, 3))
            .setLeaderEpoch(5).setStartLeaderEpoch(5).setStartOffset(40L));
        CoordinatorMetadataImage metadata = new KRaftCoordinatorMetadataImage(delta.apply(MetadataProvenance.EMPTY));
        CoordinatorMetadataImage.TopicMetadata topic = metadata.topicMetadata(topicId).orElseThrow();
        assertFalse(topic.isPartitionDeleted(2));
        // The ID exists again, so it is no longer listed as removed.
        assertEquals(OptionalLong.empty(), topic.removedPartitionFinalOffset(2));
        assertEquals(3, topic.partitionCount());
        assertEquals(5, topic.partitionStartLeaderEpoch(2));
        assertEquals(0, topic.partitionStartLeaderEpoch(0));
        assertEquals(0, topic.partitionStartLeaderEpoch(9));
        assertEquals(0, topic.partitionStartLeaderEpoch(-1));
    }

    @Test
    public void testStartLeaderEpochDoesNotFollowLaterLeaderEpochs() {
        Uuid topicId = Uuid.randomUuid();
        MetadataImage image = new MetadataImageBuilder().addTopic(topicId, "foo", 3).build();
        MetadataDelta delta = new MetadataDelta.Builder().setImage(image).build();
        delta.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(2).setFinalOffset(40L));
        delta.replay(new PartitionRecord().setTopicId(topicId).setPartitionId(2).setReplicas(List.of(2, 3)).setIsr(List.of(2, 3))
            .setLeader(2).setLeaderEpoch(5).setStartLeaderEpoch(5).setStartOffset(40L));
        // The leader changes twice.
        delta.replay(new PartitionChangeRecord().setTopicId(topicId).setPartitionId(2).setLeader(3));
        delta.replay(new PartitionChangeRecord().setTopicId(topicId).setPartitionId(2).setLeader(2));
        MetadataImage recreated = delta.apply(MetadataProvenance.EMPTY);
        assertEquals(7, recreated.topics().getTopic(topicId).partitions().get(2).leaderEpoch);

        assertEquals(5, new KRaftCoordinatorMetadataImage(recreated).topicMetadata(topicId).orElseThrow().partitionStartLeaderEpoch(2));
    }

    @Test
    public void testPartitionRemovedAgainIsListedWithItsNewFinalOffset() {
        Uuid topicId = Uuid.randomUuid();
        MetadataImage image = new MetadataImageBuilder().addTopic(topicId, "foo", 3).build();
        MetadataDelta removal = new MetadataDelta.Builder().setImage(image).build();
        removal.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(2).setFinalOffset(40L));
        MetadataImage removed = removal.apply(MetadataProvenance.EMPTY);

        // An unrelated change keeps the entry.
        MetadataDelta unrelated = new MetadataDelta.Builder().setImage(removed).build();
        unrelated.replay(new PartitionChangeRecord().setTopicId(topicId).setPartitionId(0).setLeader(1));
        MetadataImage stillRemoved = unrelated.apply(MetadataProvenance.EMPTY);
        assertEquals(OptionalLong.of(40L),
            new KRaftCoordinatorMetadataImage(stillRemoved).topicMetadata(topicId).orElseThrow().removedPartitionFinalOffset(2));

        MetadataDelta recreation = new MetadataDelta.Builder().setImage(stillRemoved).build();
        recreation.replay(new PartitionRecord().setTopicId(topicId).setPartitionId(2).setReplicas(List.of(2, 3))
            .setLeaderEpoch(1).setStartLeaderEpoch(1).setStartOffset(40L));
        MetadataImage recreated = recreation.apply(MetadataProvenance.EMPTY);
        assertEquals(OptionalLong.empty(),
            new KRaftCoordinatorMetadataImage(recreated).topicMetadata(topicId).orElseThrow().removedPartitionFinalOffset(2));

        MetadataDelta secondRemoval = new MetadataDelta.Builder().setImage(recreated).build();
        secondRemoval.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(2).setFinalOffset(55L));
        CoordinatorMetadataImage.TopicMetadata topic = new KRaftCoordinatorMetadataImage(secondRemoval.apply(MetadataProvenance.EMPTY))
            .topicMetadata(topicId).orElseThrow();
        assertTrue(topic.isPartitionDeleted(2));
        assertEquals(OptionalLong.of(55L), topic.removedPartitionFinalOffset(2));
        assertEquals(0, topic.partitionStartLeaderEpoch(2));
    }

    @Test
    public void testDrainingPartitionIsNotDeleted() {
        Uuid topicId = Uuid.randomUuid();
        MetadataImage image = new MetadataImageBuilder().addTopic(topicId, "foo", 3).build();
        MetadataDelta delta = new MetadataDelta.Builder().setImage(image).build();
        delta.replay(new PartitionDrainingRecord().setTopicId(topicId).setPartitionId(2)
            .setWriteFenceMs(500L).setDeadlineMs(1000L).setWritesFenced(true).setSealed(true).setFinalOffset(40L));
        CoordinatorMetadataImage.TopicMetadata topic = new KRaftCoordinatorMetadataImage(delta.apply(MetadataProvenance.EMPTY))
            .topicMetadata(topicId).orElseThrow();

        // Even a sealed partition whose final offset is known exists until it is removed.
        assertFalse(topic.isPartitionDeleted(2));
        assertEquals(OptionalLong.empty(), topic.removedPartitionFinalOffset(2));
        assertEquals(0, topic.partitionStartLeaderEpoch(2));
        assertEquals(3, topic.partitionCount());
    }

    @Test
    public void testTopicCreatedAgainUnderTheSameNameListsNoRemovedPartitions() {
        Uuid topicId = Uuid.randomUuid();
        Uuid newTopicId = Uuid.randomUuid();
        MetadataImage image = new MetadataImageBuilder().addTopic(topicId, "foo", 3).build();
        MetadataDelta delta = new MetadataDelta.Builder().setImage(image).build();
        delta.replay(new RemovePartitionRecord().setTopicId(topicId).setPartitionId(2).setFinalOffset(40L));
        delta.replay(new RemoveTopicRecord().setTopicId(topicId));
        delta.replay(new TopicRecord().setTopicId(newTopicId).setName("foo"));
        delta.replay(new PartitionRecord().setTopicId(newTopicId).setPartitionId(0).setReplicas(List.of(0, 1)));
        CoordinatorMetadataImage metadata = new KRaftCoordinatorMetadataImage(delta.apply(MetadataProvenance.EMPTY));

        assertTrue(metadata.topicMetadata(topicId).isEmpty());
        CoordinatorMetadataImage.TopicMetadata topic = metadata.topicMetadata("foo").orElseThrow();
        assertEquals(newTopicId, topic.id());
        assertFalse(topic.isPartitionDeleted(2));
        assertEquals(OptionalLong.empty(), topic.removedPartitionFinalOffset(2));
    }

    @Test
    public void testTopicMetadataWithoutKnowledgeOfRemovedPartitions() {
        // An implementation that does not override the methods reports that nothing was removed or created again.
        CoordinatorMetadataImage.TopicMetadata topic = new CoordinatorMetadataImage.TopicMetadata() {
            @Override
            public String name() {
                return "foo";
            }

            @Override
            public Uuid id() {
                return Uuid.ZERO_UUID;
            }

            @Override
            public int partitionCount() {
                return 3;
            }

            @Override
            public List<String> partitionRacks(int partitionId) {
                return List.of();
            }
        };

        for (int partitionId : List.of(-1, 0, 2, 3, 100)) {
            assertFalse(topic.isPartitionDeleted(partitionId));
            assertEquals(OptionalLong.empty(), topic.removedPartitionFinalOffset(partitionId));
            assertEquals(0, topic.partitionStartLeaderEpoch(partitionId));
        }
    }

    @Test
    public void testEmptyImageHasNoTopicMetadata() {
        assertTrue(CoordinatorMetadataImage.EMPTY.topicMetadata("foo").isEmpty());
        assertTrue(CoordinatorMetadataImage.EMPTY.topicMetadata(Uuid.randomUuid()).isEmpty());
        assertTrue(new KRaftCoordinatorMetadataImage(MetadataImage.EMPTY).topicMetadata("foo").isEmpty());
    }

}
