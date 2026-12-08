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
package org.apache.kafka.coordinator.share;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.DeleteShareGroupStateRequestData;
import org.apache.kafka.common.message.DeleteShareGroupStateResponseData;
import org.apache.kafka.common.message.InitializeShareGroupStateRequestData;
import org.apache.kafka.common.message.InitializeShareGroupStateResponseData;
import org.apache.kafka.common.message.ReadShareGroupStateRequestData;
import org.apache.kafka.common.message.ReadShareGroupStateResponseData;
import org.apache.kafka.common.message.ReadShareGroupStateSummaryRequestData;
import org.apache.kafka.common.message.ReadShareGroupStateSummaryResponseData;
import org.apache.kafka.common.message.WriteShareGroupStateRequestData;
import org.apache.kafka.common.message.WriteShareGroupStateResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.DeleteShareGroupStateResponse;
import org.apache.kafka.common.requests.InitializeShareGroupStateResponse;
import org.apache.kafka.common.requests.ReadShareGroupStateResponse;
import org.apache.kafka.common.requests.ReadShareGroupStateSummaryResponse;
import org.apache.kafka.common.requests.WriteShareGroupStateResponse;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetrics;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetricsShard;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorResult;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.common.runtime.MockCoordinatorTimer;
import org.apache.kafka.coordinator.share.generated.ShareSnapshotKey;
import org.apache.kafka.coordinator.share.generated.ShareSnapshotValue;
import org.apache.kafka.coordinator.share.generated.ShareUpdateKey;
import org.apache.kafka.coordinator.share.generated.ShareUpdateValue;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.server.share.SharePartitionKey;
import org.apache.kafka.server.share.persister.PartitionFactory;
import org.apache.kafka.server.share.persister.PersisterStateBatch;
import org.apache.kafka.timeline.SnapshotRegistry;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * Share-group state of a partition whose ID was removed and created again. The state that was recorded for the
 * removed data has a leader epoch below the start leader epoch of the partition; it is neither read nor written
 * and is replaced by an initialization.
 * <p>
 * The topic has three partitions. Partition 2 was removed and created again; it now starts at leader epoch 5.
 * State exists for the partitions 0 and 2, recorded at leader epoch 1 and state epoch 3.
 */
class ShareStateRecreatedPartitionTest {
    private static final String GROUP = "share-group";
    private static final String TOPIC = "source";
    private static final Uuid TOPIC_ID = new Uuid(107L, 109L);
    private static final int START_LEADER_EPOCH = 5;
    private static final int OLD_LEADER_EPOCH = 1;
    private static final int OLD_STATE_EPOCH = 3;
    private static final SharePartitionKey RECREATED = SharePartitionKey.getInstance(GROUP, TOPIC_ID, 2);
    private static final SharePartitionKey RETAINED = SharePartitionKey.getInstance(GROUP, TOPIC_ID, 0);

    @ParameterizedTest
    @ValueSource(ints = {OLD_LEADER_EPOCH, START_LEADER_EPOCH, START_LEADER_EPOCH + 1, 100})
    void stateOfTheRemovedDataIsNotRead(int requestLeaderEpoch) {
        Fixture fixture = Fixture.withRecreatedPartition();

        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> result =
            fixture.shard.readStateAndMaybeUpdateLeaderEpoch(read(2, requestLeaderEpoch));

        assertEquals(ReadShareGroupStateResponse.toErrorResponseData(TOPIC_ID, 2, Errors.INVALID_REQUEST,
            ShareCoordinatorShard.READ_UNINITIALIZED_SHARE_PARTITION.getMessage()), result.response());
        assertEquals(List.of(), result.records());
        // The leader epoch of the old state is not moved forward by the read.
        assertEquals(OLD_LEADER_EPOCH, fixture.shard.getLeaderMapValue(RECREATED));
    }

    @ParameterizedTest
    @ValueSource(ints = {OLD_LEADER_EPOCH, START_LEADER_EPOCH, START_LEADER_EPOCH + 1})
    void stateOfTheRemovedDataIsNotWritten(int requestLeaderEpoch) {
        Fixture fixture = Fixture.withRecreatedPartition();

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result =
            fixture.shard.writeState(write(2, requestLeaderEpoch, OLD_STATE_EPOCH, 12L));

        assertEquals(WriteShareGroupStateResponse.toErrorResponseData(TOPIC_ID, 2, Errors.INVALID_REQUEST,
            ShareCoordinatorShard.WRITE_UNINITIALIZED_SHARE_PARTITION.getMessage()), result.response());
        assertEquals(List.of(), result.records());
    }

    @Test
    void stateOfTheRemovedDataIsNotSummarized() {
        Fixture fixture = Fixture.withRecreatedPartition();

        CoordinatorResult<ReadShareGroupStateSummaryResponseData, CoordinatorRecord> result =
            fixture.shard.readStateSummary(summary(2));

        // The partition is reported like one that has no state yet.
        assertEquals(ReadShareGroupStateSummaryResponse.toResponseData(
            TOPIC_ID,
            2,
            PartitionFactory.UNINITIALIZED_START_OFFSET,
            PartitionFactory.UNINITIALIZED_DELIVERY_COMPLETE_COUNT,
            PartitionFactory.DEFAULT_LEADER_EPOCH,
            PartitionFactory.DEFAULT_STATE_EPOCH
        ), result.response());
        assertEquals(List.of(), result.records());
    }

    @Test
    void stateOfARetainedPartitionOfTheSameTopicIsUnaffected() {
        Fixture fixture = Fixture.withRecreatedPartition();

        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> read =
            fixture.shard.readStateAndMaybeUpdateLeaderEpoch(read(0, OLD_LEADER_EPOCH));
        assertEquals(Errors.NONE.code(), read.response().results().get(0).partitions().get(0).errorCode());
        assertEquals(10L, read.response().results().get(0).partitions().get(0).startOffset());

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> write =
            fixture.shard.writeState(write(0, OLD_LEADER_EPOCH, OLD_STATE_EPOCH, 12L));
        assertEquals(Errors.NONE.code(), write.response().results().get(0).partitions().get(0).errorCode());
        assertEquals(1, write.records().size());

        assertEquals(ReadShareGroupStateSummaryResponse.toResponseData(TOPIC_ID, 0, 10L, 0, OLD_LEADER_EPOCH, OLD_STATE_EPOCH),
            fixture.shard.readStateSummary(summary(0)).response());
    }

    @ParameterizedTest
    @ValueSource(ints = {OLD_STATE_EPOCH, OLD_STATE_EPOCH + 1, 20})
    void initializationReplacesTheStateOfTheRemovedData(int stateEpoch) {
        Fixture fixture = Fixture.withRecreatedPartition();
        InitializeShareGroupStateRequestData.PartitionData request = new InitializeShareGroupStateRequestData.PartitionData()
            .setPartition(2).setStateEpoch(stateEpoch).setStartOffset(40L);

        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> result =
            fixture.shard.initializeState(GROUP, TOPIC_ID, request);

        // Also at the state epoch of the old state: that state does not count as existing.
        assertEquals(InitializeShareGroupStateResponse.toResponseData(TOPIC_ID, 2), result.response());
        assertEquals(1, result.records().size());
        ShareSnapshotValue value = (ShareSnapshotValue) result.records().get(0).value().message();
        assertEquals(START_LEADER_EPOCH, value.leaderEpoch());
        assertEquals(stateEpoch, value.stateEpoch());
        assertEquals(40L, value.startOffset());
        assertEquals(List.of(), value.stateBatches());
        // The new snapshot follows the old one.
        assertEquals(8, value.snapshotEpoch());

        fixture.replay(result.records().get(0));
        assertEquals(START_LEADER_EPOCH, fixture.shard.getShareStateMapValue(RECREATED).leaderEpoch());
        assertEquals(START_LEADER_EPOCH, fixture.shard.getLeaderMapValue(RECREATED));
        assertEquals(stateEpoch, fixture.shard.getStateEpochMapValue(RECREATED));
        assertEquals(List.of(), fixture.shard.cleanupDeletedPartitions().records());
    }

    @Test
    void initializationRetryAfterTheReplacementWritesNothing() {
        Fixture fixture = Fixture.withRecreatedPartition();
        InitializeShareGroupStateRequestData.PartitionData request = new InitializeShareGroupStateRequestData.PartitionData()
            .setPartition(2).setStateEpoch(OLD_STATE_EPOCH).setStartOffset(40L);
        fixture.shard.initializeState(GROUP, TOPIC_ID, request).records().forEach(fixture::replay);

        // The state now exists at the requested state epoch and belongs to the recreated partition.
        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> retried =
            fixture.shard.initializeState(GROUP, TOPIC_ID, request);

        assertEquals(InitializeShareGroupStateResponse.toResponseData(TOPIC_ID, 2), retried.response());
        assertEquals(List.of(), retried.records());
    }

    @Test
    void initializationWithALowerStateEpochIsFencedUntilTheOldStateIsRemoved() {
        Fixture fixture = Fixture.withRecreatedPartition();
        InitializeShareGroupStateRequestData.PartitionData request = new InitializeShareGroupStateRequestData.PartitionData()
            .setPartition(2).setStateEpoch(OLD_STATE_EPOCH - 1).setStartOffset(40L);

        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> fenced =
            fixture.shard.initializeState(GROUP, TOPIC_ID, request);
        assertEquals(Errors.FENCED_STATE_EPOCH.code(), fenced.response().results().get(0).partitions().get(0).errorCode());
        assertEquals(List.of(), fenced.records());

        fixture.shard.cleanupDeletedPartitions().records().forEach(fixture::replay);

        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> accepted =
            fixture.shard.initializeState(GROUP, TOPIC_ID, request);
        assertEquals(InitializeShareGroupStateResponse.toResponseData(TOPIC_ID, 2), accepted.response());
        assertEquals(START_LEADER_EPOCH, ((ShareSnapshotValue) accepted.records().get(0).value().message()).leaderEpoch());
    }

    @Test
    void stateOfTheRemovedDataCanBeDeleted() {
        Fixture fixture = Fixture.withRecreatedPartition();

        CoordinatorResult<DeleteShareGroupStateResponseData, CoordinatorRecord> result = fixture.shard.deleteState(delete(2));

        assertEquals(DeleteShareGroupStateResponse.toResponseData(TOPIC_ID, 2), result.response());
        assertEquals(List.of(ShareCoordinatorRecordHelpers.newShareStateTombstoneRecord(GROUP, TOPIC_ID, 2)), result.records());
        fixture.replay(result.records().get(0));
        assertNull(fixture.shard.getShareStateMapValue(RECREATED));
        assertEquals(List.of(), fixture.shard.cleanupDeletedPartitions().records());
    }

    @Test
    void cleanupWritesATombstoneForTheStateOfTheRemovedDataOnly() {
        Fixture fixture = Fixture.withRecreatedPartition();

        List<CoordinatorRecord> records = fixture.shard.cleanupDeletedPartitions().records();

        assertEquals(List.of(ShareCoordinatorRecordHelpers.newShareStateTombstoneRecord(GROUP, TOPIC_ID, 2)), records);
        records.forEach(fixture::replay);
        assertNull(fixture.shard.getShareStateMapValue(RECREATED));
        assertNull(fixture.shard.getLeaderMapValue(RECREATED));
        assertNull(fixture.shard.getStateEpochMapValue(RECREATED));
        assertNotNull(fixture.shard.getShareStateMapValue(RETAINED));
        assertEquals(List.of(), fixture.shard.cleanupDeletedPartitions().records());
    }

    @Test
    void partitionWithoutStateAfterTheCleanupIsInitializedAtItsStartLeaderEpoch() {
        Fixture fixture = Fixture.withRecreatedPartition();
        fixture.shard.cleanupDeletedPartitions().records().forEach(fixture::replay);

        // Until it is initialized again the partition has no state, as a partition that never had any.
        assertEquals(ReadShareGroupStateResponse.toErrorResponseData(TOPIC_ID, 2, Errors.INVALID_REQUEST,
            ShareCoordinatorShard.READ_UNINITIALIZED_SHARE_PARTITION.getMessage()),
            fixture.shard.readStateAndMaybeUpdateLeaderEpoch(read(2, START_LEADER_EPOCH)).response());

        // The state epoch may even be below the one of the removed state: nothing is left to fence it.
        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> result = fixture.shard.initializeState(
            GROUP, TOPIC_ID, new InitializeShareGroupStateRequestData.PartitionData().setPartition(2).setStateEpoch(1).setStartOffset(-1L));

        ShareSnapshotValue value = (ShareSnapshotValue) result.records().get(0).value().message();
        assertEquals(START_LEADER_EPOCH, value.leaderEpoch());
        assertEquals(0, value.snapshotEpoch());
        assertEquals(1, value.stateEpoch());
    }

    @Test
    void stateInitializedSinceTheRecreationIsReadAndWritten() {
        Fixture fixture = Fixture.withRecreatedPartition();
        fixture.shard.initializeState(GROUP, TOPIC_ID,
            new InitializeShareGroupStateRequestData.PartitionData().setPartition(2).setStateEpoch(OLD_STATE_EPOCH + 1).setStartOffset(40L))
            .records().forEach(fixture::replay);

        // The leader of the recreated partition reads at the start leader epoch: no record is needed.
        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> read =
            fixture.shard.readStateAndMaybeUpdateLeaderEpoch(read(2, START_LEADER_EPOCH));
        ReadShareGroupStateResponseData.PartitionResult partition = read.response().results().get(0).partitions().get(0);
        assertEquals(Errors.NONE.code(), partition.errorCode());
        assertEquals(40L, partition.startOffset());
        assertEquals(OLD_STATE_EPOCH + 1, partition.stateEpoch());
        assertEquals(List.of(), partition.stateBatches());
        assertEquals(List.of(), read.records());

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> write =
            fixture.shard.writeState(write(2, START_LEADER_EPOCH, OLD_STATE_EPOCH + 1, 41L));
        assertEquals(WriteShareGroupStateResponse.toResponseData(TOPIC_ID, 2), write.response());
        assertInstanceOf(ShareUpdateKey.class, write.records().get(0).key());
        fixture.replay(write.records().get(0));
        assertEquals(41L, fixture.shard.getShareStateMapValue(RECREATED).startOffset());
        assertEquals(START_LEADER_EPOCH, fixture.shard.getShareStateMapValue(RECREATED).leaderEpoch());

        // A later leader reads with a higher leader epoch, which is recorded.
        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> laterRead =
            fixture.shard.readStateAndMaybeUpdateLeaderEpoch(read(2, START_LEADER_EPOCH + 2));
        assertEquals(Errors.NONE.code(), laterRead.response().results().get(0).partitions().get(0).errorCode());
        assertEquals(START_LEADER_EPOCH + 2, ((ShareUpdateValue) laterRead.records().get(0).value().message()).leaderEpoch());
        fixture.replay(laterRead.records().get(0));
        assertEquals(START_LEADER_EPOCH + 2, fixture.shard.getLeaderMapValue(RECREATED));

        // A leader epoch of the removed partition is fenced like any other old leader epoch.
        assertEquals(Errors.FENCED_LEADER_EPOCH.code(), fixture.shard.readStateAndMaybeUpdateLeaderEpoch(read(2, OLD_LEADER_EPOCH))
            .response().results().get(0).partitions().get(0).errorCode());
        assertEquals(Errors.FENCED_LEADER_EPOCH.code(), fixture.shard.writeState(write(2, OLD_LEADER_EPOCH, OLD_STATE_EPOCH + 1, 42L))
            .response().results().get(0).partitions().get(0).errorCode());

        assertEquals(ReadShareGroupStateSummaryResponse.toResponseData(TOPIC_ID, 2, 41L, 0, START_LEADER_EPOCH + 2, OLD_STATE_EPOCH + 1),
            fixture.shard.readStateSummary(summary(2)).response());
        assertEquals(List.of(), fixture.shard.cleanupDeletedPartitions().records());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, START_LEADER_EPOCH - 1})
    void stateBelowTheStartLeaderEpochBelongsToTheRemovedData(int stateLeaderEpoch) {
        Fixture fixture = new Fixture();
        fixture.replay(snapshot(2, stateLeaderEpoch));
        fixture.update(recreated(START_LEADER_EPOCH));

        assertEquals(Errors.INVALID_REQUEST.code(), fixture.shard.readStateAndMaybeUpdateLeaderEpoch(read(2, START_LEADER_EPOCH))
            .response().results().get(0).partitions().get(0).errorCode());
        assertEquals(1, fixture.shard.cleanupDeletedPartitions().records().size());
    }

    @ParameterizedTest
    @ValueSource(ints = {START_LEADER_EPOCH, START_LEADER_EPOCH + 1, 50})
    void stateAtOrAboveTheStartLeaderEpochBelongsToTheRecreatedPartition(int stateLeaderEpoch) {
        Fixture fixture = new Fixture();
        fixture.replay(snapshot(2, stateLeaderEpoch));
        fixture.update(recreated(START_LEADER_EPOCH));

        assertEquals(Errors.NONE.code(), fixture.shard.readStateAndMaybeUpdateLeaderEpoch(read(2, stateLeaderEpoch))
            .response().results().get(0).partitions().get(0).errorCode());
        assertEquals(List.of(), fixture.shard.cleanupDeletedPartitions().records());
    }

    @Test
    void stateRecordedByUpdatesIsJudgedByItsLatestLeaderEpoch() {
        Fixture fixture = new Fixture();
        fixture.update(recreated(START_LEADER_EPOCH));
        fixture.replay(snapshot(2, START_LEADER_EPOCH));
        // An update of a later leader moves the leader epoch of the state forward.
        fixture.replay(ShareCoordinatorRecordHelpers.newShareUpdateRecord(GROUP, TOPIC_ID, 2,
            new ShareGroupOffset.Builder().setSnapshotEpoch(7).setLeaderEpoch(START_LEADER_EPOCH + 3).setStartOffset(11L)
                .setStateBatches(List.of(new PersisterStateBatch(11L, 12L, (byte) 0, (short) 1))).build()));
        assertEquals(START_LEADER_EPOCH + 3, fixture.shard.getShareStateMapValue(RECREATED).leaderEpoch());
        assertEquals(List.of(), fixture.shard.cleanupDeletedPartitions().records());

        // The ID is removed and created again once more: the whole state is below the new start leader epoch.
        fixture.update(recreated(START_LEADER_EPOCH + 4));

        assertEquals(List.of(ShareCoordinatorRecordHelpers.newShareStateTombstoneRecord(GROUP, TOPIC_ID, 2)),
            fixture.shard.cleanupDeletedPartitions().records());
        assertEquals(Errors.INVALID_REQUEST.code(), fixture.shard.writeState(write(2, START_LEADER_EPOCH + 4, OLD_STATE_EPOCH, 12L))
            .response().results().get(0).partitions().get(0).errorCode());
    }

    @Test
    void partitionThatWasNeverRecreatedKeepsStateOfAnyLeaderEpoch() {
        Fixture fixture = new Fixture();
        fixture.replay(snapshot(2, 0));
        fixture.replay(snapshot(1, 7));
        fixture.update(original());

        assertEquals(Errors.NONE.code(), fixture.shard.readStateAndMaybeUpdateLeaderEpoch(read(2, 0))
            .response().results().get(0).partitions().get(0).errorCode());
        assertEquals(Errors.NONE.code(), fixture.shard.readStateAndMaybeUpdateLeaderEpoch(read(1, 7))
            .response().results().get(0).partitions().get(0).errorCode());
        assertEquals(List.of(), fixture.shard.cleanupDeletedPartitions().records());
    }

    @Test
    void stateIsNotJudgedWithoutTheTopicInTheImage() {
        Fixture fixture = new Fixture();
        fixture.replay(snapshot(2, OLD_LEADER_EPOCH));

        // An empty image and an image without the topic say nothing about the start leader epoch of the partition.
        fixture.shard.onMetadataUpdate(CoordinatorMetadataImage.EMPTY.emptyDelta(), CoordinatorMetadataImage.EMPTY);
        assertEquals(List.of(), fixture.shard.cleanupDeletedPartitions().records());
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code(), fixture.shard.readStateAndMaybeUpdateLeaderEpoch(read(2, START_LEADER_EPOCH))
            .response().results().get(0).partitions().get(0).errorCode());

        fixture.update(new MetadataImageBuilder().addTopic(new Uuid(131L, 137L), "other", 3).build());
        assertEquals(List.of(), fixture.shard.cleanupDeletedPartitions().records());
        assertNotNull(fixture.shard.getShareStateMapValue(RECREATED));
    }

    @Test
    void coldSnapshotIsNotWrittenForTheStateOfTheRemovedData() {
        Fixture fixture = Fixture.withRecreatedPartition();
        fixture.time.sleep(ShareCoordinatorTestConfig.testConfig().shareCoordinatorColdPartitionSnapshotIntervalMs() + 1);

        List<CoordinatorRecord> records = fixture.shard.snapshotColdPartitions().records();

        // A tombstone for the old state of partition 2, a fresh snapshot for partition 0.
        assertEquals(2, records.size());
        assertTrue(records.contains(ShareCoordinatorRecordHelpers.newShareStateTombstoneRecord(GROUP, TOPIC_ID, 2)));
        CoordinatorRecord snapshot = records.stream().filter(record -> record.value() != null).findFirst().orElseThrow();
        assertEquals(0, ((ShareSnapshotKey) snapshot.key()).partition());
        assertEquals(8, ((ShareSnapshotValue) snapshot.value().message()).snapshotEpoch());
    }

    @Test
    void coldSnapshotKeepsTheLeaderEpochOfStateInitializedSinceTheRecreation() {
        Fixture fixture = Fixture.withRecreatedPartition();
        fixture.shard.initializeState(GROUP, TOPIC_ID,
            new InitializeShareGroupStateRequestData.PartitionData().setPartition(2).setStateEpoch(OLD_STATE_EPOCH + 1).setStartOffset(40L))
            .records().forEach(fixture::replay);
        fixture.time.sleep(ShareCoordinatorTestConfig.testConfig().shareCoordinatorColdPartitionSnapshotIntervalMs() + 1);

        List<CoordinatorRecord> records = fixture.shard.snapshotColdPartitions().records();

        assertEquals(2, records.size());
        records.forEach(record -> assertNotNull(record.value()));
        CoordinatorRecord snapshot = records.stream()
            .filter(record -> ((ShareSnapshotKey) record.key()).partition() == 2).findFirst().orElseThrow();
        assertEquals(START_LEADER_EPOCH, ((ShareSnapshotValue) snapshot.value().message()).leaderEpoch());
        records.forEach(fixture::replay);
        assertEquals(List.of(), fixture.shard.cleanupDeletedPartitions().records());
    }

    private static MetadataImage original() {
        return new MetadataImageBuilder().addTopic(TOPIC_ID, TOPIC, 3).build();
    }

    private static MetadataImage recreated(int startLeaderEpoch) {
        return PartitionChanges.on(original())
            .remove(TOPIC_ID, 2, 40L)
            .recreate(TOPIC_ID, 2, startLeaderEpoch, 40L)
            .image();
    }

    private static CoordinatorRecord snapshot(int partition, int leaderEpoch) {
        return ShareCoordinatorRecordHelpers.newShareSnapshotRecord(GROUP, TOPIC_ID, partition,
            new ShareGroupOffset.Builder().setSnapshotEpoch(7).setStateEpoch(OLD_STATE_EPOCH).setLeaderEpoch(leaderEpoch)
                .setStartOffset(10L).setDeliveryCompleteCount(0)
                .setStateBatches(List.of(new PersisterStateBatch(10L, 11L, (byte) 0, (short) 1)))
                .setCreateTimestamp(0L).setWriteTimestamp(0L).build());
    }

    private static ReadShareGroupStateRequestData read(int partition, int leaderEpoch) {
        return new ReadShareGroupStateRequestData().setGroupId(GROUP).setTopics(List.of(
            new ReadShareGroupStateRequestData.ReadStateData().setTopicId(TOPIC_ID).setPartitions(List.of(
                new ReadShareGroupStateRequestData.PartitionData().setPartition(partition).setLeaderEpoch(leaderEpoch)))));
    }

    private static ReadShareGroupStateSummaryRequestData summary(int partition) {
        return new ReadShareGroupStateSummaryRequestData().setGroupId(GROUP).setTopics(List.of(
            new ReadShareGroupStateSummaryRequestData.ReadStateSummaryData().setTopicId(TOPIC_ID).setPartitions(List.of(
                new ReadShareGroupStateSummaryRequestData.PartitionData().setPartition(partition).setLeaderEpoch(START_LEADER_EPOCH)))));
    }

    private static WriteShareGroupStateRequestData write(int partition, int leaderEpoch, int stateEpoch, long startOffset) {
        return new WriteShareGroupStateRequestData().setGroupId(GROUP).setTopics(List.of(
            new WriteShareGroupStateRequestData.WriteStateData().setTopicId(TOPIC_ID).setPartitions(List.of(
                new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(partition)
                    .setLeaderEpoch(leaderEpoch)
                    .setStateEpoch(stateEpoch)
                    .setStartOffset(startOffset)
                    .setDeliveryCompleteCount(0)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(startOffset).setLastOffset(startOffset + 1)
                        .setDeliveryState((byte) 0).setDeliveryCount((short) 1)))))));
    }

    private static DeleteShareGroupStateRequestData delete(int partition) {
        return new DeleteShareGroupStateRequestData().setGroupId(GROUP).setTopics(List.of(
            new DeleteShareGroupStateRequestData.DeleteStateData().setTopicId(TOPIC_ID).setPartitions(List.of(
                new DeleteShareGroupStateRequestData.PartitionData().setPartition(partition)))));
    }

    private static final class Fixture {
        private final MockTime time = new MockTime();
        private final SnapshotRegistry registry = new SnapshotRegistry(new LogContext());
        private final ShareCoordinatorShard shard = new ShareCoordinatorShard(new LogContext(), ShareCoordinatorTestConfig.testConfig(),
            mock(CoordinatorMetrics.class), mock(CoordinatorMetricsShard.class), registry, time, new MockCoordinatorTimer<>(time));
        private long nextOffset = 0L;

        /** State of the partitions 0 and 2 from before the removal, and an image in which partition 2 exists again. */
        private static Fixture withRecreatedPartition() {
            Fixture fixture = new Fixture();
            fixture.replay(snapshot(2, OLD_LEADER_EPOCH));
            fixture.replay(snapshot(0, OLD_LEADER_EPOCH));
            fixture.update(recreated(START_LEADER_EPOCH));
            return fixture;
        }

        private void replay(CoordinatorRecord record) {
            registry.idempotentCreateSnapshot(nextOffset);
            shard.replay(nextOffset++, -1L, (short) -1, record);
        }

        private void update(MetadataImage image) {
            PartitionChanges unchanged = PartitionChanges.on(image);
            shard.onMetadataUpdate(unchanged.coordinatorDelta(), unchanged.coordinatorImage());
        }
    }
}
