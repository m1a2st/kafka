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
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.group.generated.ShareGroupStatePartitionMetadataKey;
import org.apache.kafka.coordinator.group.generated.ShareGroupStatePartitionMetadataValue;
import org.apache.kafka.coordinator.group.generated.ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup.InitMapValue;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup.ShareGroupStatePartitionMetadataInfo;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupBuilder;
import org.apache.kafka.server.common.ApiMessageAndVersion;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The start leader epochs in the record of the share-group initialization state: the tagged field
 * {@code PartitionStartLeaderEpochs} of {@code ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo}.
 */
public class ShareGroupStatePartitionMetadataRecordTest {
    private static final String GROUP = "share-group";
    private static final String TOPIC = "topic";
    private static final String OTHER_TOPIC = "other-topic";
    private static final Uuid TOPIC_ID = new Uuid(3L, 5L);
    private static final Uuid OTHER_TOPIC_ID = new Uuid(7L, 9L);

    /** IDs whose iteration order in a hash set differs from their natural order and from their insertion order. */
    private static final List<Integer> SCATTERED_PARTITIONS = List.of(33, 1, 17, 0, 48, 16, 32, 5, 21, 100);

    @Test
    public void testRecordWithoutEpochsDoesNotWriteTheField() {
        CoordinatorRecord record = GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0, 1), 0L)),
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(2, 3), 0L, Map.of(2, 0))),
            Map.of());

        ShareGroupStatePartitionMetadataValue value = value(record);
        assertEquals(List.of(), value.initializingTopics().get(0).partitionStartLeaderEpochs());
        assertEquals(List.of(), value.initializedTopics().get(0).partitionStartLeaderEpochs());
        // The version of the record is unchanged.
        assertEquals(0, record.value().version());

        // The record is byte for byte the record that is written without knowledge of the field.
        ShareGroupStatePartitionMetadataValue withoutField = new ShareGroupStatePartitionMetadataValue()
            .setInitializingTopics(List.of(new TopicPartitionsInfo().setTopicId(TOPIC_ID).setTopicName(TOPIC)
                .setPartitions(value.initializingTopics().get(0).partitions())))
            .setInitializedTopics(List.of(new TopicPartitionsInfo().setTopicId(TOPIC_ID).setTopicName(TOPIC)
                .setPartitions(value.initializedTopics().get(0).partitions())))
            .setDeletingTopics(List.of());
        GroupCoordinatorRecordSerde serde = new GroupCoordinatorRecordSerde();
        assertArrayEquals(
            serde.serializeValue(CoordinatorRecord.record(record.key(), new ApiMessageAndVersion(withoutField, (short) 0))),
            serde.serializeValue(record));
    }

    @Test
    public void testRecordWithEpochsListsThemInTheOrderOfItsPartitions() {
        Map<Integer, Integer> epochs = Map.of(33, 4, 0, 9, 16, 2, 100, 7);
        CoordinatorRecord record = GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(),
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, new HashSet<>(SCATTERED_PARTITIONS), 0L, epochs)),
            Map.of());

        TopicPartitionsInfo info = value(record).initializedTopics().get(0);

        assertEquals(new HashSet<>(SCATTERED_PARTITIONS), new HashSet<>(info.partitions()));
        assertEquals(info.partitions().size(), info.partitionStartLeaderEpochs().size());
        for (int i = 0; i < info.partitions().size(); i++) {
            // A partition without an epoch is listed with 0 so that the positions stay aligned.
            assertEquals(epochs.getOrDefault(info.partitions().get(i), 0), info.partitionStartLeaderEpochs().get(i),
                "Start leader epoch of partition " + info.partitions().get(i));
        }
    }

    @Test
    public void testEpochsAreWrittenForEachTopicAndEachSetOnItsOwn() {
        CoordinatorRecord record = GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(
                TOPIC_ID, new InitMapValue(TOPIC, Set.of(0), 0L, Map.of(0, 3)),
                OTHER_TOPIC_ID, new InitMapValue(OTHER_TOPIC, Set.of(0), 0L)),
            Map.of(
                TOPIC_ID, new InitMapValue(TOPIC, Set.of(1), 0L),
                OTHER_TOPIC_ID, new InitMapValue(OTHER_TOPIC, Set.of(1), 0L, Map.of(1, 6))),
            Map.of());

        ShareGroupStatePartitionMetadataValue value = value(record);

        assertEquals(List.of(3), byTopic(value.initializingTopics()).get(TOPIC_ID).partitionStartLeaderEpochs());
        assertEquals(List.of(), byTopic(value.initializingTopics()).get(OTHER_TOPIC_ID).partitionStartLeaderEpochs());
        assertEquals(List.of(), byTopic(value.initializedTopics()).get(TOPIC_ID).partitionStartLeaderEpochs());
        assertEquals(List.of(6), byTopic(value.initializedTopics()).get(OTHER_TOPIC_ID).partitionStartLeaderEpochs());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRecordSurvivesSerializationAndReplay(boolean withEpochs) {
        Map<Integer, Integer> initializingEpochs = withEpochs ? Map.of(5, 11, 21, 12) : Map.of();
        Map<Integer, Integer> initializedEpochs = withEpochs ? Map.of(33, 4, 0, 9, 16, 2, 100, 7) : Map.of();
        CoordinatorRecord record = GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(5, 21, 48), 0L, initializingEpochs)),
            Map.of(
                TOPIC_ID, new InitMapValue(TOPIC, new HashSet<>(SCATTERED_PARTITIONS), 0L, initializedEpochs),
                OTHER_TOPIC_ID, new InitMapValue(OTHER_TOPIC, Set.of(0, 1), 0L)),
            Map.of(new Uuid(11L, 13L), "deleting-topic"));

        GroupCoordinatorRecordSerde serde = new GroupCoordinatorRecordSerde();
        CoordinatorRecord read = serde.deserialize(
            ByteBuffer.wrap(serde.serializeKey(record)), ByteBuffer.wrap(serde.serializeValue(record)));
        assertEquals(record, read);

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();
        context.replay(read);

        ShareGroupStatePartitionMetadataInfo state = context.groupMetadataManager.shareGroupStatePartitionMetadata().get(GROUP);
        assertEquals(Set.of(5, 21, 48), state.initializingTopics().get(TOPIC_ID).partitions());
        assertEquals(initializingEpochs, state.initializingTopics().get(TOPIC_ID).startLeaderEpochs());
        assertEquals(new HashSet<>(SCATTERED_PARTITIONS), state.initializedTopics().get(TOPIC_ID).partitions());
        assertEquals(initializedEpochs, state.initializedTopics().get(TOPIC_ID).startLeaderEpochs());
        assertEquals(Set.of(0, 1), state.initializedTopics().get(OTHER_TOPIC_ID).partitions());
        assertEquals(Map.of(), state.initializedTopics().get(OTHER_TOPIC_ID).startLeaderEpochs());
        assertEquals(Set.of(new Uuid(11L, 13L)), state.deletingTopics());

        // The state writes the record that it was read from.
        CoordinatorRecord rewritten = GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            state.initializingTopics(), state.initializedTopics(), Map.of(new Uuid(11L, 13L), "deleting-topic"));
        context.replay(rewritten);
        ShareGroupStatePartitionMetadataInfo replayedAgain = context.groupMetadataManager.shareGroupStatePartitionMetadata().get(GROUP);
        assertEquals(initializingEpochs, replayedAgain.initializingTopics().get(TOPIC_ID).startLeaderEpochs());
        assertEquals(initializedEpochs, replayedAgain.initializedTopics().get(TOPIC_ID).startLeaderEpochs());
    }

    @Test
    public void testRecordWithEpochsIsLargerOnlyByTheTaggedField() {
        GroupCoordinatorRecordSerde serde = new GroupCoordinatorRecordSerde();
        Set<Integer> partitions = new LinkedHashSet<>(List.of(0, 1, 2));
        byte[] withoutEpochs = serde.serializeValue(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(), Map.of(TOPIC_ID, new InitMapValue(TOPIC, partitions, 0L)), Map.of()));
        byte[] withEpochs = serde.serializeValue(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(), Map.of(TOPIC_ID, new InitMapValue(TOPIC, partitions, 0L, Map.of(2, 1))), Map.of()));

        // Tag, size, array length and three int32 values.
        assertEquals(withoutEpochs.length + 1 + 1 + 1 + 3 * Integer.BYTES, withEpochs.length);
    }

    @Test
    public void testReplayOfARecordWrittenWithoutTheFieldGivesTheEpochZero() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();

        context.replay(record(
            List.of(new TopicPartitionsInfo().setTopicId(TOPIC_ID).setTopicName(TOPIC).setPartitions(List.of(2, 0))),
            List.of(new TopicPartitionsInfo().setTopicId(TOPIC_ID).setTopicName(TOPIC).setPartitions(List.of(1, 3)))));

        ShareGroupStatePartitionMetadataInfo state = context.groupMetadataManager.shareGroupStatePartitionMetadata().get(GROUP);
        assertEquals(new InitMapValue(TOPIC, Set.of(0, 2), context.time.milliseconds()), state.initializingTopics().get(TOPIC_ID));
        assertEquals(new InitMapValue(TOPIC, Set.of(1, 3), context.time.milliseconds()), state.initializedTopics().get(TOPIC_ID));
        assertEquals(0, state.initializedTopics().get(TOPIC_ID).startLeaderEpoch(1));
    }

    @Test
    public void testReplayAssignsEachEpochToThePartitionAtItsPosition() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();

        context.replay(record(
            List.of(new TopicPartitionsInfo().setTopicId(TOPIC_ID).setTopicName(TOPIC)
                .setPartitions(List.of(4)).setPartitionStartLeaderEpochs(List.of(8))),
            List.of(new TopicPartitionsInfo().setTopicId(TOPIC_ID).setTopicName(TOPIC)
                .setPartitions(List.of(5, 1, 9, 0)).setPartitionStartLeaderEpochs(List.of(7, 0, 3, 0)))));

        ShareGroupStatePartitionMetadataInfo state = context.groupMetadataManager.shareGroupStatePartitionMetadata().get(GROUP);
        assertEquals(Map.of(4, 8), state.initializingTopics().get(TOPIC_ID).startLeaderEpochs());
        assertEquals(Set.of(0, 1, 5, 9), state.initializedTopics().get(TOPIC_ID).partitions());
        assertEquals(Map.of(5, 7, 9, 3), state.initializedTopics().get(TOPIC_ID).startLeaderEpochs());
    }

    @Test
    public void testReplayIgnoresEpochsThatAreNotAlignedWithThePartitions() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();

        // An epoch cannot be attributed to a partition when the two lists have different lengths.
        context.replay(record(
            List.of(new TopicPartitionsInfo().setTopicId(TOPIC_ID).setTopicName(TOPIC)
                .setPartitions(List.of(0, 1, 2)).setPartitionStartLeaderEpochs(List.of(4))),
            List.of(new TopicPartitionsInfo().setTopicId(TOPIC_ID).setTopicName(TOPIC)
                .setPartitions(List.of(3)).setPartitionStartLeaderEpochs(List.of(4, 5)))));

        ShareGroupStatePartitionMetadataInfo state = context.groupMetadataManager.shareGroupStatePartitionMetadata().get(GROUP);
        assertEquals(Set.of(0, 1, 2), state.initializingTopics().get(TOPIC_ID).partitions());
        assertEquals(Map.of(), state.initializingTopics().get(TOPIC_ID).startLeaderEpochs());
        assertEquals(Set.of(3), state.initializedTopics().get(TOPIC_ID).partitions());
        assertEquals(Map.of(), state.initializedTopics().get(TOPIC_ID).startLeaderEpochs());
    }

    @Test
    public void testLaterRecordReplacesTheEpochsOfTheEarlierOne() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroup(new ShareGroupBuilder(GROUP, 10)).build();
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(), Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0, 1), 0L, Map.of(1, 3))), Map.of()));

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(GROUP,
            Map.of(), Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(0, 1), 0L, Map.of(0, 2))), Map.of()));

        assertEquals(Map.of(0, 2), context.groupMetadataManager.shareGroupStatePartitionMetadata().get(GROUP)
            .initializedTopics().get(TOPIC_ID).startLeaderEpochs());
    }

    @Test
    public void testCombiningInitializationStateKeepsTheEpochs() {
        Map<Uuid, InitMapValue> combined = GroupMetadataManager.combineInitMaps(
            Map.of(
                TOPIC_ID, new InitMapValue(TOPIC, Set.of(0, 2), 0L, Map.of(2, 5)),
                OTHER_TOPIC_ID, new InitMapValue(OTHER_TOPIC, Set.of(0), 0L, Map.of(0, 9))),
            Map.of(TOPIC_ID, new InitMapValue(TOPIC, Set.of(1, 3), 1L, Map.of(1, 3))));

        assertEquals(Set.of(0, 1, 2, 3), combined.get(TOPIC_ID).partitions());
        assertEquals(Map.of(1, 3, 2, 5), combined.get(TOPIC_ID).startLeaderEpochs());
        assertEquals(Map.of(0, 9), combined.get(OTHER_TOPIC_ID).startLeaderEpochs());
        assertTrue(GroupMetadataManager.stripInitValue(combined).get(TOPIC_ID).containsAll(Set.of(0, 1, 2, 3)));
    }

    private static CoordinatorRecord record(List<TopicPartitionsInfo> initializing, List<TopicPartitionsInfo> initialized) {
        return CoordinatorRecord.record(
            new ShareGroupStatePartitionMetadataKey().setGroupId(GROUP),
            new ApiMessageAndVersion(new ShareGroupStatePartitionMetadataValue()
                .setInitializingTopics(initializing)
                .setInitializedTopics(initialized)
                .setDeletingTopics(List.of()), (short) 0));
    }

    private static ShareGroupStatePartitionMetadataValue value(CoordinatorRecord record) {
        return (ShareGroupStatePartitionMetadataValue) record.value().message();
    }

    private static Map<Uuid, TopicPartitionsInfo> byTopic(List<TopicPartitionsInfo> infos) {
        Map<Uuid, TopicPartitionsInfo> byTopic = new HashMap<>();
        infos.forEach(info -> byTopic.put(info.topicId(), info));
        return byTopic;
    }
}
