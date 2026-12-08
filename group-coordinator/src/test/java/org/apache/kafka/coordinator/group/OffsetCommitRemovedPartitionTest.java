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
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.StaleMemberEpochException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.message.OffsetCommitResponseData;
import org.apache.kafka.common.message.OffsetFetchRequestData;
import org.apache.kafka.common.message.OffsetFetchResponseData;
import org.apache.kafka.common.message.TxnOffsetCommitRequestData;
import org.apache.kafka.common.message.TxnOffsetCommitResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.TransactionResult;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorResult;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.group.OffsetMetadataManagerTest.OffsetMetadataManagerTestContext;
import org.apache.kafka.coordinator.group.classic.ClassicGroup;
import org.apache.kafka.coordinator.group.classic.ClassicGroupMember;
import org.apache.kafka.coordinator.group.classic.ClassicGroupState;
import org.apache.kafka.coordinator.group.metrics.GroupCoordinatorMetrics;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroup;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroupMember;
import org.apache.kafka.image.MetadataImage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.stream.Stream;

import static org.apache.kafka.coordinator.group.AssignmentTestUtil.mkAssignmentWithEpochs;
import static org.apache.kafka.coordinator.group.AssignmentTestUtil.mkTopicAssignmentWithEpochs;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Offset commits and offset fetches for the partitions that the metadata image of the coordinator lists as
 * removed.
 * <p>
 * A commit at or below the final offset of the removed partition is the position of a consumer in that
 * partition, which members still commit while they give the partition up. It is accepted like any other commit;
 * cleanup removes it later unless it equals the final offset. A commit above the final offset can only belong to
 * a partition that was created again with the ID and that the coordinator does not see yet: it is rejected with
 * {@code UNKNOWN_TOPIC_OR_PARTITION}, which the client retries.
 * <p>
 * The topic {@code foo} had four partitions; partition 3 was removed at the final offset 30 and partition 2 at
 * the final offset 20. The topic {@code baz} had two partitions; partition 1 was removed at the final offset 0.
 * The topic {@code bar} has three partitions and none was removed.
 */
public class OffsetCommitRemovedPartitionTest {
    private static final String GROUP = "group";
    private static final String TOPIC = "foo";
    private static final String OTHER_TOPIC = "bar";
    private static final String EMPTY_TOPIC = "baz";
    private static final Uuid TOPIC_ID = new Uuid(3L, 5L);
    private static final Uuid OTHER_TOPIC_ID = new Uuid(7L, 9L);
    private static final Uuid EMPTY_TOPIC_ID = new Uuid(19L, 23L);
    private static final long FINAL_OFFSET_2 = 20L;
    private static final long FINAL_OFFSET_3 = 30L;
    private static final long PRODUCER_ID = 42L;

    /** An OffsetCommit request, or a TxnOffsetCommit request of the producer 42. */
    private enum Kind { PLAIN, TRANSACTIONAL }

    private static Stream<Arguments> kindsWithAndWithoutTopicId() {
        return Stream.of(Kind.values()).flatMap(kind -> Stream.of(Arguments.of(kind, false), Arguments.of(kind, true)));
    }

    private static Stream<Arguments> offsetsAroundTheFinalOffset() {
        List<Arguments> arguments = new ArrayList<>();
        for (Kind kind : Kind.values()) {
            for (boolean withTopicId : List.of(false, true)) {
                // foo-2 ended at offset 20.
                arguments.add(Arguments.of(kind, withTopicId, TOPIC, 2, 0L, Errors.NONE));
                arguments.add(Arguments.of(kind, withTopicId, TOPIC, 2, FINAL_OFFSET_2 - 1, Errors.NONE));
                arguments.add(Arguments.of(kind, withTopicId, TOPIC, 2, FINAL_OFFSET_2, Errors.NONE));
                arguments.add(Arguments.of(kind, withTopicId, TOPIC, 2, FINAL_OFFSET_2 + 1, Errors.UNKNOWN_TOPIC_OR_PARTITION));
                arguments.add(Arguments.of(kind, withTopicId, TOPIC, 2, Long.MAX_VALUE, Errors.UNKNOWN_TOPIC_OR_PARTITION));
                // baz-1 never held a record and ended at offset 0.
                arguments.add(Arguments.of(kind, withTopicId, EMPTY_TOPIC, 1, 0L, Errors.NONE));
                arguments.add(Arguments.of(kind, withTopicId, EMPTY_TOPIC, 1, 1L, Errors.UNKNOWN_TOPIC_OR_PARTITION));
                arguments.add(Arguments.of(kind, withTopicId, EMPTY_TOPIC, 1, Long.MAX_VALUE, Errors.UNKNOWN_TOPIC_OR_PARTITION));
            }
        }
        return arguments.stream();
    }

    @ParameterizedTest
    @MethodSource("offsetsAroundTheFinalOffset")
    public void testCommitForARemovedPartitionIsAcceptedUpToItsFinalOffset(
        Kind kind,
        boolean withTopicId,
        String topic,
        int partition,
        long offset,
        Errors expectedError
    ) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        Uuid requestTopicId = withTopicId ? idOf(topic) : Uuid.ZERO_UUID;

        Outcome outcome = commit(context, kind, topic(topic, requestTopicId, at(partition, offset)));

        assertEquals(expectedError, outcome.error(topic, partition));
        if (expectedError == Errors.NONE) {
            assertEquals(List.of(offsetRecord(context, topic, requestTopicId, partition, offset)), outcome.records());
            assertEquals(offset, stored(context, kind, GROUP, topic, partition));
        } else {
            assertEquals(List.of(), outcome.records());
            assertNull(stored(context, kind, GROUP, topic, partition));
            assertFalse(context.hasOffset(GROUP, topic, partition));
        }
    }

    @ParameterizedTest
    @MethodSource("kindsWithAndWithoutTopicId")
    public void testEachPartitionOfARequestIsJudgedOnItsOwn(Kind kind, boolean withTopicId) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        Uuid topicId = withTopicId ? TOPIC_ID : Uuid.ZERO_UUID;
        Uuid emptyTopicId = withTopicId ? EMPTY_TOPIC_ID : Uuid.ZERO_UUID;

        Outcome outcome = commit(context, kind,
            // An existing partition, a removed one below its final offset, one at its final offset, another existing one.
            topic(TOPIC, topicId, at(0, 10L), at(2, FINAL_OFFSET_2 - 1), at(3, FINAL_OFFSET_3), at(1, 11L)),
            // A removed partition above its final offset, an existing one.
            topic(EMPTY_TOPIC, emptyTopicId, at(1, 1L), at(0, 5L)),
            topic(OTHER_TOPIC, Uuid.ZERO_UUID, at(2, 22L)));

        Map<String, Map<Integer, Errors>> expected = new LinkedHashMap<>();
        expected.put(TOPIC, orderedErrors(0, Errors.NONE, 2, Errors.NONE, 3, Errors.NONE, 1, Errors.NONE));
        expected.put(EMPTY_TOPIC, orderedErrors(1, Errors.UNKNOWN_TOPIC_OR_PARTITION, 0, Errors.NONE));
        expected.put(OTHER_TOPIC, orderedErrors(2, Errors.NONE));
        assertEquals(expected, outcome.errors());
        assertEquals(List.copyOf(expected.keySet()), List.copyOf(outcome.errors().keySet()));
        assertEquals(List.of(0, 2, 3, 1), List.copyOf(outcome.errors().get(TOPIC).keySet()));
        // Records are written for the accepted offsets only, in the order of the request.
        assertEquals(List.of(
            offsetRecord(context, TOPIC, topicId, 0, 10L),
            offsetRecord(context, TOPIC, topicId, 2, FINAL_OFFSET_2 - 1),
            offsetRecord(context, TOPIC, topicId, 3, FINAL_OFFSET_3),
            offsetRecord(context, TOPIC, topicId, 1, 11L),
            offsetRecord(context, EMPTY_TOPIC, emptyTopicId, 0, 5L),
            offsetRecord(context, OTHER_TOPIC, Uuid.ZERO_UUID, 2, 22L)
        ), outcome.records());
        // Only the accepted offsets are counted as commits.
        verify(context.metrics, times(1)).record(GroupCoordinatorMetrics.OFFSET_COMMITS_SENSOR_NAME, 6);

        assertEquals(10L, stored(context, kind, GROUP, TOPIC, 0));
        assertEquals(FINAL_OFFSET_2 - 1, stored(context, kind, GROUP, TOPIC, 2));
        assertEquals(FINAL_OFFSET_3, stored(context, kind, GROUP, TOPIC, 3));
        assertEquals(11L, stored(context, kind, GROUP, TOPIC, 1));
        assertEquals(5L, stored(context, kind, GROUP, EMPTY_TOPIC, 0));
        assertEquals(22L, stored(context, kind, GROUP, OTHER_TOPIC, 2));
        assertNull(stored(context, kind, GROUP, EMPTY_TOPIC, 1));
    }

    @ParameterizedTest
    @MethodSource("kindsWithAndWithoutTopicId")
    public void testOffsetsAboveBelowAndAtTheFinalOffsetsInOneRequest(Kind kind, boolean withTopicId) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        Uuid topicId = withTopicId ? TOPIC_ID : Uuid.ZERO_UUID;
        Uuid emptyTopicId = withTopicId ? EMPTY_TOPIC_ID : Uuid.ZERO_UUID;

        Outcome outcome = commit(context, kind,
            topic(TOPIC, topicId, at(2, FINAL_OFFSET_2 + 1), at(3, 5L)),
            topic(EMPTY_TOPIC, emptyTopicId, at(1, 0L)));

        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, outcome.error(TOPIC, 2));
        assertEquals(Errors.NONE, outcome.error(TOPIC, 3));
        assertEquals(Errors.NONE, outcome.error(EMPTY_TOPIC, 1));
        assertEquals(List.of(
            offsetRecord(context, TOPIC, topicId, 3, 5L),
            offsetRecord(context, EMPTY_TOPIC, emptyTopicId, 1, 0L)
        ), outcome.records());
        assertNull(stored(context, kind, GROUP, TOPIC, 2));
        assertEquals(5L, stored(context, kind, GROUP, TOPIC, 3));
        assertEquals(0L, stored(context, kind, GROUP, EMPTY_TOPIC, 1));
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    public void testRequestWithOnlyOffsetsAboveTheFinalOffsetsWritesNothingAndIsNotCounted(Kind kind) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();

        Outcome outcome = commit(context, kind,
            topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 + 1), at(3, FINAL_OFFSET_3 + 1)),
            topic(EMPTY_TOPIC, EMPTY_TOPIC_ID, at(1, 1L)));

        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, outcome.error(TOPIC, 2));
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, outcome.error(TOPIC, 3));
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, outcome.error(EMPTY_TOPIC, 1));
        assertEquals(List.of(), outcome.records());
        assertTrue(context.groupHasNoOffsets(GROUP));
        verify(context.metrics, never()).record(eq(GroupCoordinatorMetrics.OFFSET_COMMITS_SENSOR_NAME), anyDouble());
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    public void testTooLargeMetadataIsReportedBeforeTheFinalOffsetIsLookedAt(Kind kind) {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder()
            .withOffsetMetadataMaxSize(5)
            .build();
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(removedImage()));

        Outcome outcome = commit(context, kind,
            topic(TOPIC, TOPIC_ID,
                new Commit(0, 10L, "too large"),
                new Commit(2, FINAL_OFFSET_2 + 1, "too large"),
                new Commit(3, FINAL_OFFSET_3 - 1, "small")),
            topic(EMPTY_TOPIC, EMPTY_TOPIC_ID,
                new Commit(1, 1L, "small"),
                new Commit(0, 0L, "too large")));

        assertEquals(Errors.OFFSET_METADATA_TOO_LARGE, outcome.error(TOPIC, 0));
        assertEquals(Errors.OFFSET_METADATA_TOO_LARGE, outcome.error(TOPIC, 2));
        assertEquals(Errors.NONE, outcome.error(TOPIC, 3));
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, outcome.error(EMPTY_TOPIC, 1));
        assertEquals(Errors.OFFSET_METADATA_TOO_LARGE, outcome.error(EMPTY_TOPIC, 0));
        assertEquals(List.of(offsetRecord(context, TOPIC, TOPIC_ID, 3, FINAL_OFFSET_3 - 1, "small")), outcome.records());
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    public void testCommitAboveTheFinalOffsetLeavesAStoredOffsetUntouched(Kind kind) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 2, FINAL_OFFSET_2, 0);

        Outcome outcome = commit(context, kind, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 + 5)));

        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, outcome.error(TOPIC, 2));
        assertEquals(List.of(), outcome.records());
        assertEquals(FINAL_OFFSET_2, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        assertFalse(context.offsetMetadataManager.hasPendingTransactionalOffsets(GROUP, TOPIC, 2));
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    public void testCommitNamingAnotherTopicIdIsNotJudgedByTheRemovedPartitionsOfThisTopic(Kind kind) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        // The request was built against a topic of the same name and another ID, which the image does not hold.
        Uuid requestTopicId = new Uuid(11L, 13L);

        Outcome outcome = commit(context, kind, topic(TOPIC, requestTopicId, at(2, FINAL_OFFSET_2 + 5), at(3, 5L)));

        assertEquals(Errors.NONE, outcome.error(TOPIC, 2));
        assertEquals(Errors.NONE, outcome.error(TOPIC, 3));
        assertEquals(List.of(
            offsetRecord(context, TOPIC, requestTopicId, 2, FINAL_OFFSET_2 + 5),
            offsetRecord(context, TOPIC, requestTopicId, 3, 5L)
        ), outcome.records());
        // The offsets record their own topic ID, so cleanup does not take them for offsets of the removed partitions.
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    public void testCommitIsAcceptedForExistingAndNeverAllocatedIdsAndUnknownTopicsAtAnyOffset(Kind kind) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();

        Outcome outcome = commit(context, kind,
            // Partition 1 exists; the topic never had the partitions 4 and 100.
            topic(TOPIC, TOPIC_ID, at(1, 1000L), at(4, Long.MAX_VALUE), at(100, 100L)),
            topic("unknown-topic", Uuid.ZERO_UUID, at(2, FINAL_OFFSET_2 + 1), at(3, Long.MAX_VALUE)));

        outcome.errors().forEach((topic, partitions) -> partitions.forEach((partition, error) ->
            assertEquals(Errors.NONE, error, topic + "-" + partition)));
        assertEquals(5, outcome.records().size());
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    public void testCommitIsAcceptedBeforeTheFirstImageAndWithAnEmptyImage(Kind kind) {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();

        assertEquals(Errors.NONE, commit(context, kind, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 + 1))).error(TOPIC, 2));

        context.offsetMetadataManager.onMetadataUpdate(CoordinatorMetadataImage.EMPTY);

        assertEquals(Errors.NONE, commit(context, kind, topic(TOPIC, TOPIC_ID, at(3, Long.MAX_VALUE))).error(TOPIC, 3));
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    public void testCommitForADrainingPartitionIsAcceptedAtAnyOffset(Kind kind) {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.offsetMetadataManager.onMetadataUpdate(
            PartitionChanges.on(original()).drain(TOPIC_ID, 3).drain(TOPIC_ID, 2).coordinatorImage());

        // A draining partition exists. Where it will end is not known yet, so no offset is judged.
        Outcome outcome = commit(context, kind, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2), at(3, 1000L)));

        assertEquals(Errors.NONE, outcome.error(TOPIC, 2));
        assertEquals(Errors.NONE, outcome.error(TOPIC, 3));
        assertEquals(2, outcome.records().size());
        assertEquals(FINAL_OFFSET_2, stored(context, kind, GROUP, TOPIC, 2));
        assertEquals(1000L, stored(context, kind, GROUP, TOPIC, 3));
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    public void testAcceptedCommitBelowTheFinalOffsetIsRemovedByTheNextCleanup(Kind kind) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        assertEquals(Errors.NONE, commit(context, kind, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 - 1))).error(TOPIC, 2));
        assertEquals(FINAL_OFFSET_2 - 1, stored(context, kind, GROUP, TOPIC, 2));

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();

        assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), records);
        records.forEach(context::replay);
        assertNull(stored(context, kind, GROUP, TOPIC, 2));
        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
        if (kind == Kind.TRANSACTIONAL) {
            // The transaction cannot bring the offset back.
            context.replayEndTransactionMarker(PRODUCER_ID, TransactionResult.COMMIT);
            assertFalse(context.hasOffset(GROUP, TOPIC, 2));
        }
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    public void testAcceptedCommitEqualToTheFinalOffsetIsKeptByCleanup(Kind kind) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        assertEquals(Errors.NONE, commit(context, kind, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2))).error(TOPIC, 2));

        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        assertEquals(FINAL_OFFSET_2, stored(context, kind, GROUP, TOPIC, 2));

        if (kind == Kind.TRANSACTIONAL) {
            context.replayEndTransactionMarker(PRODUCER_ID, TransactionResult.COMMIT);
        }
        assertEquals(FINAL_OFFSET_2, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    public void testCommitAcceptedAfterACleanupIsRemovedByTheFollowingCleanup(Kind kind) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset("earlier-group", TOPIC, 2, 5L, 0);
        // The cleanup that the removal triggered has run.
        context.offsetMetadataManager.cleanupDeletedPartitions().forEach(context::replay);
        assertFalse(context.hasOffset("earlier-group", TOPIC, 2));

        // A member that gives the partition up commits its position afterwards.
        assertEquals(Errors.NONE, commit(context, kind, topic(TOPIC, TOPIC_ID, at(2, 7L), at(3, FINAL_OFFSET_3))).error(TOPIC, 2));
        assertEquals(7L, stored(context, kind, GROUP, TOPIC, 2));

        // The periodic cleanup removes it and keeps the offset that equals the final offset.
        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();
        assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), records);
        records.forEach(context::replay);
        assertNull(stored(context, kind, GROUP, TOPIC, 2));
        assertEquals(FINAL_OFFSET_3, stored(context, kind, GROUP, TOPIC, 3));
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
    }

    @Test
    public void testAcceptedCommitBelowTheFinalOffsetReplacesAKeptOffset() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 2, FINAL_OFFSET_2, 0);
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());

        // The last commit of a group is its position, as for any partition.
        assertEquals(Errors.NONE, commit(context, Kind.PLAIN, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 - 1))).error(TOPIC, 2));
        assertEquals(FINAL_OFFSET_2 - 1, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();
        assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), records);
        records.forEach(context::replay);
        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
    }

    @ParameterizedTest
    @EnumSource(TransactionResult.class)
    public void testPendingCommitBelowTheFinalOffsetNextToAKeptOffset(TransactionResult result) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 2, FINAL_OFFSET_2, 0);
        assertEquals(Errors.NONE, commit(context, Kind.TRANSACTIONAL, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 - 1))).error(TOPIC, 2));

        // A tombstone would remove the kept offset together with the pending one, so none is written yet.
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        context.replayEndTransactionMarker(PRODUCER_ID, result);
        context.offsetMetadataManager.cleanupDeletedPartitions().forEach(context::replay);

        if (result == TransactionResult.ABORT) {
            assertEquals(FINAL_OFFSET_2, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        } else {
            // The committed transaction moved the group to an offset of the removed data.
            assertFalse(context.hasOffset(GROUP, TOPIC, 2));
        }
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
    }

    private static Stream<Arguments> transactionResultsBeforeAndAfterCleanup() {
        return Stream.of(TransactionResult.values()).flatMap(result -> Stream.of(Arguments.of(result, false), Arguments.of(result, true)));
    }

    @ParameterizedTest
    @MethodSource("transactionResultsBeforeAndAfterCleanup")
    public void testTransactionalCommitBelowTheFinalOffsetAndTheEndOfItsTransaction(TransactionResult result, boolean cleanupBeforeTheMarker) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        Outcome outcome = commit(context, Kind.TRANSACTIONAL, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 - 1), at(1, 11L)));
        assertEquals(Errors.NONE, outcome.error(TOPIC, 2));
        assertEquals(2, outcome.records().size());

        if (cleanupBeforeTheMarker) {
            List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();
            assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), records);
            records.forEach(context::replay);
            assertNull(context.offsetMetadataManager.pendingTransactionalOffset(PRODUCER_ID, GROUP, TOPIC, 2));
        }
        // The transaction ends without being held up by the removed partition.
        context.replayEndTransactionMarker(PRODUCER_ID, result);

        if (result == TransactionResult.COMMIT && !cleanupBeforeTheMarker) {
            // The offset became the committed offset of the group and is removed by the next cleanup.
            assertEquals(FINAL_OFFSET_2 - 1, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
            List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();
            assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), records);
            records.forEach(context::replay);
        }
        assertFalse(context.hasOffset(GROUP, TOPIC, 2));
        assertEquals(result == TransactionResult.COMMIT, context.hasOffset(GROUP, TOPIC, 1));
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
    }

    @ParameterizedTest
    @EnumSource(TransactionResult.class)
    public void testTransactionalCommitEqualToTheFinalOffsetAndTheEndOfItsTransaction(TransactionResult result) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        assertEquals(Errors.NONE, commit(context, Kind.TRANSACTIONAL, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2))).error(TOPIC, 2));
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());

        context.replayEndTransactionMarker(PRODUCER_ID, result);

        if (result == TransactionResult.COMMIT) {
            assertEquals(FINAL_OFFSET_2, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
        } else {
            assertFalse(context.hasOffset(GROUP, TOPIC, 2));
        }
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    public void testCommitAboveTheFinalOffsetIsAcceptedOnceTheImageShowsTheIdAgain(Kind kind) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        // The partition has been created again and written to; the image of this coordinator still lists the
        // ID as removed.
        Outcome rejected = commit(context, kind, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 + 5)));
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, rejected.error(TOPIC, 2));
        assertEquals(List.of(), rejected.records());

        context.offsetMetadataManager.onMetadataUpdate(
            PartitionChanges.on(removedImage()).recreate(TOPIC_ID, 2, 4, FINAL_OFFSET_2).coordinatorImage());

        // The client retries the same commit.
        Outcome accepted = commit(context, kind, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 + 5)));
        assertEquals(Errors.NONE, accepted.error(TOPIC, 2));
        assertEquals(List.of(offsetRecord(context, TOPIC, TOPIC_ID, 2, FINAL_OFFSET_2 + 5)), accepted.records());
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        assertEquals(FINAL_OFFSET_2 + 5, stored(context, kind, GROUP, TOPIC, 2));
        if (kind == Kind.TRANSACTIONAL) {
            context.replayEndTransactionMarker(PRODUCER_ID, TransactionResult.COMMIT);
            assertEquals(FINAL_OFFSET_2 + 5, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
            assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        }

        // Partition 3 is still removed and still judged by its final offset.
        Outcome other = commit(context, kind, topic(TOPIC, TOPIC_ID, at(3, FINAL_OFFSET_3 + 1)));
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, other.error(TOPIC, 3));
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    public void testCommitEqualToTheFinalOffsetAcceptedWhileTheImageLagsStaysValid(Kind kind) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        // The group read the removed partition to its end, or is at the start of the recreated one: both are
        // the same offset, so the commit is right whichever partition the client meant.
        assertEquals(Errors.NONE, commit(context, kind, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2))).error(TOPIC, 2));
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());

        context.offsetMetadataManager.onMetadataUpdate(
            PartitionChanges.on(removedImage()).recreate(TOPIC_ID, 2, 4, FINAL_OFFSET_2).coordinatorImage());

        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        if (kind == Kind.TRANSACTIONAL) {
            context.replayEndTransactionMarker(PRODUCER_ID, TransactionResult.COMMIT);
        }
        assertEquals(FINAL_OFFSET_2, context.fetchOffsets(GROUP, List.of(
            new OffsetFetchRequestData.OffsetFetchRequestTopics().setName(TOPIC).setPartitionIndexes(List.of(2))
        ), Long.MAX_VALUE).get(0).partitions().get(0).committedOffset());
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    public void testCommitBelowTheFinalOffsetIsLeftAloneOnceTheIdExistsAgain(Kind kind) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        assertEquals(Errors.NONE, commit(context, kind, topic(TOPIC, TOPIC_ID, at(2, 5L))).error(TOPIC, 2));

        // The ID is created again before a cleanup has removed the offset.
        context.offsetMetadataManager.onMetadataUpdate(
            PartitionChanges.on(removedImage()).recreate(TOPIC_ID, 2, 4, FINAL_OFFSET_2).coordinatorImage());

        // It is below the start of the recreated partition and handled like an offset that retention overtook.
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        assertEquals(5L, stored(context, kind, GROUP, TOPIC, 2));
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    public void testIdRemovedAgainIsJudgedByItsNewFinalOffset(Kind kind) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        MetadataImage recreated = PartitionChanges.on(removedImage()).recreate(TOPIC_ID, 2, 4, FINAL_OFFSET_2).image();
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(recreated));
        context.offsetMetadataManager.onMetadataUpdate(PartitionChanges.on(recreated).remove(TOPIC_ID, 2, 40L).coordinatorImage());

        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, commit(context, kind, topic(TOPIC, TOPIC_ID, at(2, 41L))).error(TOPIC, 2));
        // Above the first final offset and below the second one.
        assertEquals(Errors.NONE, commit(context, kind, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 + 5))).error(TOPIC, 2));
        assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), context.offsetMetadataManager.cleanupDeletedPartitions());

        assertEquals(Errors.NONE, commit(context, kind, topic(TOPIC, TOPIC_ID, at(2, 40L))).error(TOPIC, 2));
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        assertEquals(40L, stored(context, kind, GROUP, TOPIC, 2));
    }

    @Test
    public void testSimpleGroupIsCreatedByACommitForARemovedPartition() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();

        // A consumer without group management, or the admin client.
        assertEquals(Errors.NONE, commit(context, Kind.PLAIN, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2))).error(TOPIC, 2));

        ClassicGroup group = context.groupMetadataManager.getOrMaybeCreateClassicGroup(GROUP, false);
        assertTrue(group.isInState(ClassicGroupState.EMPTY));
        assertEquals(FINAL_OFFSET_2, context.offsetMetadataManager.offset(GROUP, TOPIC, 2).committedOffset);
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    public void testClassicGroupMemberCommit(Kind kind) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        stableClassicGroup(context);

        Outcome outcome = commit(context, kind, "member", 1,
            topic(TOPIC, TOPIC_ID, at(0, 10L), at(2, FINAL_OFFSET_2 - 1), at(3, FINAL_OFFSET_3 + 1)),
            topic(EMPTY_TOPIC, EMPTY_TOPIC_ID, at(1, 0L)));

        assertEquals(Errors.NONE, outcome.error(TOPIC, 0));
        assertEquals(Errors.NONE, outcome.error(TOPIC, 2));
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, outcome.error(TOPIC, 3));
        assertEquals(Errors.NONE, outcome.error(EMPTY_TOPIC, 1));
        assertEquals(3, outcome.records().size());
    }

    @Test
    public void testClassicGroupMemberCommitsItsPositionsWhileTheGroupRebalances() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        ClassicGroup group = stableClassicGroup(context);
        // The removal makes the members rejoin. Before a member rejoins, it commits the positions of the
        // partitions that it owned, the removed ones included.
        group.transitionTo(ClassicGroupState.PREPARING_REBALANCE);

        Outcome outcome = commit(context, Kind.PLAIN, "member", 1,
            topic(TOPIC, TOPIC_ID, at(0, 10L), at(2, FINAL_OFFSET_2 - 3), at(3, FINAL_OFFSET_3)));

        // The commit succeeds at once, so the rebalance is not held up by the removed partitions.
        assertEquals(Errors.NONE, outcome.error(TOPIC, 0));
        assertEquals(Errors.NONE, outcome.error(TOPIC, 2));
        assertEquals(Errors.NONE, outcome.error(TOPIC, 3));
        assertEquals(3, outcome.records().size());

        List<CoordinatorRecord> records = context.offsetMetadataManager.cleanupDeletedPartitions();
        assertEquals(List.of(tombstone(GROUP, TOPIC, 2)), records);
        records.forEach(context::replay);
        assertEquals(10L, context.offsetMetadataManager.offset(GROUP, TOPIC, 0).committedOffset);
        assertEquals(FINAL_OFFSET_3, context.offsetMetadataManager.offset(GROUP, TOPIC, 3).committedOffset);
    }

    @Test
    public void testClassicGroupValidationStillAppliesToACommitForRemovedPartitions() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        ClassicGroup group = stableClassicGroup(context);
        group.transitionTo(ClassicGroupState.PREPARING_REBALANCE);
        group.transitionTo(ClassicGroupState.COMPLETING_REBALANCE);

        assertThrows(RebalanceInProgressException.class, () -> commit(context, Kind.PLAIN, "member", 1,
            topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 - 1))));
        assertThrows(RebalanceInProgressException.class, () -> commit(context, Kind.PLAIN, "member", 1,
            topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 + 1))));
        assertThrows(UnknownMemberIdException.class, () -> commit(context, Kind.PLAIN, "unknown-member", 1,
            topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 - 1))));
    }

    @Test
    public void testConsumerGroupValidationStillAppliesToACommitForRemovedPartitions() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.groupMetadataManager.getOrMaybeCreatePersistedConsumerGroup(GROUP, true);

        for (long offset : List.of(FINAL_OFFSET_2 - 1, FINAL_OFFSET_2, FINAL_OFFSET_2 + 1)) {
            assertThrows(UnknownMemberIdException.class, () -> commit(context, Kind.PLAIN, "unknown-member", 10,
                topic(TOPIC, TOPIC_ID, at(2, offset))));
        }
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    public void testConsumerGroupMemberCommit(Kind kind) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        ConsumerGroup group = context.groupMetadataManager.getOrMaybeCreatePersistedConsumerGroup(GROUP, true);
        group.updateMember(new ConsumerGroupMember.Builder("member")
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setAssignedPartitions(mkAssignmentWithEpochs(mkTopicAssignmentWithEpochs(TOPIC_ID, 10, 0, 1)))
            .build());

        Outcome outcome = commit(context, kind, "member", 10,
            topic(TOPIC, TOPIC_ID, at(0, 10L), at(2, FINAL_OFFSET_2), at(3, FINAL_OFFSET_3 + 1)));

        assertEquals(Errors.NONE, outcome.error(TOPIC, 0));
        assertEquals(Errors.NONE, outcome.error(TOPIC, 2));
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, outcome.error(TOPIC, 3));
        assertEquals(List.of(
            offsetRecord(context, TOPIC, TOPIC_ID, 0, 10L),
            offsetRecord(context, TOPIC, TOPIC_ID, 2, FINAL_OFFSET_2)
        ), outcome.records());
    }

    @Test
    public void testConsumerGroupMemberCommitsARemovedPartitionThatItIsRevoking() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        ConsumerGroup group = context.groupMetadataManager.getOrMaybeCreatePersistedConsumerGroup(GROUP, true);
        // The member was assigned the partitions at epoch 5. The removed ones are being revoked from it.
        group.updateMember(new ConsumerGroupMember.Builder("member")
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setAssignedPartitions(mkAssignmentWithEpochs(mkTopicAssignmentWithEpochs(TOPIC_ID, 5, 0, 1)))
            .setPartitionsPendingRevocation(mkAssignmentWithEpochs(mkTopicAssignmentWithEpochs(TOPIC_ID, 5, 2, 3)))
            .build());

        // It commits its positions while it gives the partitions up, with an epoch that it had when it owned them.
        Outcome outcome = commit(context, Kind.PLAIN, "member", 7,
            topic(TOPIC, TOPIC_ID, at(0, 10L), at(2, FINAL_OFFSET_2 - 1), at(3, FINAL_OFFSET_3)));

        assertEquals(Errors.NONE, outcome.error(TOPIC, 0));
        assertEquals(Errors.NONE, outcome.error(TOPIC, 2));
        assertEquals(Errors.NONE, outcome.error(TOPIC, 3));
        assertEquals(3, outcome.records().size());
    }

    @Test
    public void testConsumerGroupMemberWithAnOlderEpochAndARemovedPartitionThatItDoesNotOwn() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        ConsumerGroup group = context.groupMetadataManager.getOrMaybeCreatePersistedConsumerGroup(GROUP, true);
        group.updateMember(new ConsumerGroupMember.Builder("member")
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setAssignedPartitions(mkAssignmentWithEpochs(mkTopicAssignmentWithEpochs(TOPIC_ID, 5, 0)))
            .build());

        // An offset above the final offset is answered for its partition before the ownership is looked at.
        Outcome outcome = commit(context, Kind.PLAIN, "member", 7,
            topic(TOPIC, TOPIC_ID, at(0, 10L), at(2, FINAL_OFFSET_2 + 1)));
        assertEquals(Errors.NONE, outcome.error(TOPIC, 0));
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, outcome.error(TOPIC, 2));

        // An offset at or below it is validated like the offset of any partition: the member does not own the
        // partition at the epoch of the request, so the request fails as it does for an existing partition.
        assertThrows(StaleMemberEpochException.class, () -> commit(context, Kind.PLAIN, "member", 7,
            topic(TOPIC, TOPIC_ID, at(0, 10L), at(2, FINAL_OFFSET_2))));
        assertThrows(StaleMemberEpochException.class, () -> commit(context, Kind.PLAIN, "member", 7,
            topic(TOPIC, TOPIC_ID, at(1, 10L))));
    }

    @Test
    public void testGroupThatReadToTheEndResumesAtTheStartOfTheRecreatedPartition() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        MetadataImage draining = PartitionChanges.on(original()).drain(TOPIC_ID, 3).drain(TOPIC_ID, 2).image();
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(draining));
        // While partition 2 drains, one group reads it to its end and two others stay behind.
        commit(context, Kind.PLAIN, "at-the-end", null, -1, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2)));
        commit(context, Kind.PLAIN, "behind", null, -1, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 - 3)));
        commit(context, Kind.PLAIN, "late", null, -1, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 - 5)));

        // The partitions are removed and the offsets cleaned up.
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(removedImage()));
        context.offsetMetadataManager.cleanupDeletedPartitions().forEach(context::replay);
        // The third group finishes the records that it had fetched and commits its position afterwards.
        assertEquals(Errors.NONE, commit(context, Kind.PLAIN, "late", null, -1, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2))).error(TOPIC, 2));

        // Partition 2 is created again and starts at the final offset of the removed partition.
        context.offsetMetadataManager.onMetadataUpdate(
            PartitionChanges.on(removedImage()).recreate(TOPIC_ID, 2, 4, FINAL_OFFSET_2).coordinatorImage());
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        List<OffsetFetchRequestData.OffsetFetchRequestTopics> request = List.of(
            new OffsetFetchRequestData.OffsetFetchRequestTopics().setName(TOPIC).setTopicId(TOPIC_ID).setPartitionIndexes(List.of(2)));

        // The groups that had read to the end continue with the first new record, whatever their reset policy.
        assertEquals(FINAL_OFFSET_2, context.fetchOffsets("at-the-end", request, Long.MAX_VALUE).get(0).partitions().get(0).committedOffset());
        assertEquals(FINAL_OFFSET_2, context.fetchOffsets("late", request, Long.MAX_VALUE).get(0).partitions().get(0).committedOffset());
        // The group that was behind has no committed offset and follows its reset policy.
        assertEquals(-1L, context.fetchOffsets("behind", request, Long.MAX_VALUE).get(0).partitions().get(0).committedOffset());

        // All groups commit their progress on the recreated partition.
        for (String group : List.of("at-the-end", "behind", "late")) {
            Outcome outcome = commit(context, Kind.PLAIN, group, null, -1, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 + 4)));
            assertEquals(Errors.NONE, outcome.error(TOPIC, 2));
            assertEquals(FINAL_OFFSET_2 + 4, context.fetchOffsets(group, request, Long.MAX_VALUE).get(0).partitions().get(0).committedOffset());
        }
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testAcceptedOffsetsAreFetchedUntilTheCleanup(boolean requireStable) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        commit(context, Kind.PLAIN, topic(TOPIC, TOPIC_ID, at(0, 5L), at(2, FINAL_OFFSET_2 - 1), at(3, FINAL_OFFSET_3)));
        context.commit();
        List<OffsetFetchRequestData.OffsetFetchRequestTopics> request = List.of(
            new OffsetFetchRequestData.OffsetFetchRequestTopics().setName(TOPIC).setPartitionIndexes(List.of(0, 2, 3)));

        // Fetching does not consult the list of removed partitions.
        assertEquals(List.of(
            fetchedPartition(0, 5L, -1, ""),
            fetchedPartition(2, FINAL_OFFSET_2 - 1, -1, ""),
            fetchedPartition(3, FINAL_OFFSET_3, -1, "")
        ), context.fetchOffsets(GROUP, request, requireStable ? Long.MAX_VALUE : context.lastCommittedOffset).get(0).partitions());
        assertEquals(Map.of(0, 5L, 2, FINAL_OFFSET_2 - 1, 3, FINAL_OFFSET_3),
            allOffsets(context, GROUP, requireStable ? Long.MAX_VALUE : context.lastCommittedOffset));

        context.offsetMetadataManager.cleanupDeletedPartitions().forEach(context::replay);
        context.commit();

        assertEquals(List.of(
            fetchedPartition(0, 5L, -1, ""),
            fetchedPartition(2, -1L, -1, ""),
            fetchedPartition(3, FINAL_OFFSET_3, -1, "")
        ), context.fetchOffsets(GROUP, request, requireStable ? Long.MAX_VALUE : context.lastCommittedOffset).get(0).partitions());
        assertEquals(Map.of(0, 5L, 3, FINAL_OFFSET_3),
            allOffsets(context, GROUP, requireStable ? Long.MAX_VALUE : context.lastCommittedOffset));
    }

    @Test
    public void testPendingOffsetOfARemovedPartitionMakesItsFetchUnstableUntilTheCleanup() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        commit(context, Kind.TRANSACTIONAL, topic(TOPIC, TOPIC_ID, at(2, FINAL_OFFSET_2 - 1)));
        List<OffsetFetchRequestData.OffsetFetchRequestTopics> request = List.of(
            new OffsetFetchRequestData.OffsetFetchRequestTopics().setName(TOPIC).setPartitionIndexes(List.of(2)));

        assertEquals(Errors.UNSTABLE_OFFSET_COMMIT.code(),
            context.fetchOffsets(GROUP, request, Long.MAX_VALUE).get(0).partitions().get(0).errorCode());

        context.offsetMetadataManager.cleanupDeletedPartitions().forEach(context::replay);

        assertEquals(List.of(fetchedPartition(2, -1L, -1, "")),
            context.fetchOffsets(GROUP, request, Long.MAX_VALUE).get(0).partitions());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testKeptOffsetIsReturnedByOffsetFetch(boolean requireStable) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 0, 5L, 1);
        context.commitOffset(GROUP, TOPIC, 2, FINAL_OFFSET_2, 1);
        context.commitOffset(GROUP, TOPIC, 3, 7L, 1);
        context.offsetMetadataManager.cleanupDeletedPartitions().forEach(context::replay);
        context.commit();

        List<OffsetFetchResponseData.OffsetFetchResponseTopics> fetched = context.fetchOffsets(GROUP, List.of(
            new OffsetFetchRequestData.OffsetFetchRequestTopics().setName(TOPIC).setPartitionIndexes(List.of(0, 2, 3))
        ), requireStable ? Long.MAX_VALUE : context.lastCommittedOffset);

        // The kept offset is the position at which the group resumes when the ID is created again. The offset
        // of partition 3 was removed, so the group follows its reset policy there.
        assertEquals(List.of(
            fetchedPartition(0, 5L, 1, "metadata"),
            fetchedPartition(2, FINAL_OFFSET_2, 1, "metadata"),
            fetchedPartition(3, -1L, -1, "")
        ), fetched.get(0).partitions());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testKeptOffsetIsReturnedWhenAllOffsetsAreFetched(boolean requireStable) {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 0, 5L, 1);
        context.commitOffset(GROUP, TOPIC, 2, FINAL_OFFSET_2, 1);
        context.commitOffset(GROUP, TOPIC, 3, 7L, 1);
        context.offsetMetadataManager.cleanupDeletedPartitions().forEach(context::replay);
        context.commit();

        assertEquals(Map.of(0, 5L, 2, FINAL_OFFSET_2),
            allOffsets(context, GROUP, requireStable ? Long.MAX_VALUE : context.lastCommittedOffset));
    }

    @Test
    public void testOffsetsOfARemovedPartitionAreReturnedUntilTheirTombstonesAreCommitted() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 3, 7L, 1);
        context.commit();
        List<OffsetFetchRequestData.OffsetFetchRequestTopics> request = List.of(
            new OffsetFetchRequestData.OffsetFetchRequestTopics().setName(TOPIC).setPartitionIndexes(List.of(3)));

        assertEquals(7L, context.fetchOffsets(GROUP, request, context.lastCommittedOffset).get(0).partitions().get(0).committedOffset());

        context.offsetMetadataManager.cleanupDeletedPartitions().forEach(context::replay);

        // A fetch that reads committed state still sees the offset until the tombstone is committed.
        assertEquals(7L, context.fetchOffsets(GROUP, request, context.lastCommittedOffset).get(0).partitions().get(0).committedOffset());
        assertEquals(-1L, context.fetchOffsets(GROUP, request, Long.MAX_VALUE).get(0).partitions().get(0).committedOffset());

        context.commit();
        assertEquals(-1L, context.fetchOffsets(GROUP, request, context.lastCommittedOffset).get(0).partitions().get(0).committedOffset());
    }

    @Test
    public void testKeptOffsetWithAnOpenTransactionIsUnstable() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 2, FINAL_OFFSET_2, 1);
        context.commitOffset(PRODUCER_ID, GROUP, TOPIC, 2, FINAL_OFFSET_2, 1, 0L);
        assertEquals(List.of(), context.offsetMetadataManager.cleanupDeletedPartitions());
        List<OffsetFetchRequestData.OffsetFetchRequestTopics> request = List.of(
            new OffsetFetchRequestData.OffsetFetchRequestTopics().setName(TOPIC).setPartitionIndexes(List.of(2)));

        assertEquals(Errors.UNSTABLE_OFFSET_COMMIT.code(),
            context.fetchOffsets(GROUP, request, Long.MAX_VALUE).get(0).partitions().get(0).errorCode());

        context.replayEndTransactionMarker(PRODUCER_ID, TransactionResult.COMMIT);

        assertEquals(List.of(fetchedPartition(2, FINAL_OFFSET_2, 1, "metadata")),
            context.fetchOffsets(GROUP, request, Long.MAX_VALUE).get(0).partitions());
    }

    @Test
    public void testFetchForARemovedPartitionWithoutAnOffsetReturnsNoOffset() {
        OffsetMetadataManagerTestContext context = contextWithRemovedPartitions();
        context.commitOffset(GROUP, TOPIC, 0, 5L, 1);

        List<OffsetFetchResponseData.OffsetFetchResponseTopics> fetched = context.fetchOffsets(GROUP, List.of(
            new OffsetFetchRequestData.OffsetFetchRequestTopics().setName(TOPIC).setPartitionIndexes(List.of(2, 3))
        ), Long.MAX_VALUE);

        assertEquals(List.of(fetchedPartition(2, -1L, -1, ""), fetchedPartition(3, -1L, -1, "")), fetched.get(0).partitions());
    }

    private static OffsetMetadataManagerTestContext contextWithRemovedPartitions() {
        OffsetMetadataManagerTestContext context = new OffsetMetadataManagerTestContext.Builder().build();
        context.offsetMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataImage(removedImage()));
        return context;
    }

    private static MetadataImage original() {
        return new MetadataImageBuilder()
            .addTopic(TOPIC_ID, TOPIC, 4)
            .addTopic(OTHER_TOPIC_ID, OTHER_TOPIC, 3)
            .addTopic(EMPTY_TOPIC_ID, EMPTY_TOPIC, 2)
            .build();
    }

    private static MetadataImage removedImage() {
        return PartitionChanges.on(original())
            .remove(TOPIC_ID, 3, FINAL_OFFSET_3)
            .remove(TOPIC_ID, 2, FINAL_OFFSET_2)
            .remove(EMPTY_TOPIC_ID, 1, 0L)
            .image();
    }

    private static Uuid idOf(String topic) {
        return switch (topic) {
            case TOPIC -> TOPIC_ID;
            case OTHER_TOPIC -> OTHER_TOPIC_ID;
            case EMPTY_TOPIC -> EMPTY_TOPIC_ID;
            default -> throw new IllegalArgumentException(topic);
        };
    }

    /** A classic group in the Stable state at generation 1 with the member {@code member}. */
    private static ClassicGroup stableClassicGroup(OffsetMetadataManagerTestContext context) {
        ClassicGroup group = context.groupMetadataManager.getOrMaybeCreateClassicGroup(GROUP, true);
        group.add(new ClassicGroupMember(
            "member",
            Optional.empty(),
            "client-id",
            "host",
            5000,
            5000,
            "consumer",
            new JoinGroupRequestData.JoinGroupRequestProtocolCollection(List.of(
                new JoinGroupRequestData.JoinGroupRequestProtocol().setName("range").setMetadata(new byte[0])
            ).iterator())
        ));
        group.transitionTo(ClassicGroupState.PREPARING_REBALANCE);
        group.initNextGeneration();
        assertEquals(1, group.generationId());
        group.transitionTo(ClassicGroupState.STABLE);
        return group;
    }

    /** The offset that a commit of the given kind left behind: the committed one, or the one pending in the transaction. */
    private static Long stored(OffsetMetadataManagerTestContext context, Kind kind, String group, String topic, int partition) {
        OffsetAndMetadata offset = kind == Kind.PLAIN
            ? context.offsetMetadataManager.offset(group, topic, partition)
            : context.offsetMetadataManager.pendingTransactionalOffset(PRODUCER_ID, group, topic, partition);
        return offset == null ? null : offset.committedOffset;
    }

    private static Map<Integer, Long> allOffsets(OffsetMetadataManagerTestContext context, String group, long committedOffset) {
        List<OffsetFetchResponseData.OffsetFetchResponseTopics> fetched = context.fetchAllOffsets(group, committedOffset);
        assertEquals(1, fetched.size());
        assertEquals(TOPIC, fetched.get(0).name());
        Map<Integer, Long> offsets = new HashMap<>();
        fetched.get(0).partitions().forEach(partition -> offsets.put(partition.partitionIndex(), partition.committedOffset()));
        return offsets;
    }

    private static CoordinatorRecord tombstone(String group, String topic, int partition) {
        return GroupCoordinatorRecordHelpers.newOffsetCommitTombstoneRecord(group, topic, partition);
    }

    /** The offset to commit for one partition. */
    private record Commit(int partition, long offset, String metadata) { }

    /** The offsets to commit for the partitions of one topic, in the order of the request. */
    private record TopicCommits(String topic, Uuid topicId, List<Commit> commits) { }

    /** The error of each partition by topic, in the order of the response, and the records that were written. */
    private record Outcome(Map<String, Map<Integer, Errors>> errors, List<CoordinatorRecord> records) {
        private Errors error(String topic, int partition) {
            Errors error = errors.get(topic).get(partition);
            assertNotNull(error, "No result for " + topic + "-" + partition);
            return error;
        }
    }

    private static Commit at(int partition, long offset) {
        return new Commit(partition, offset, null);
    }

    private static TopicCommits topic(String topic, Uuid topicId, Commit... commits) {
        return new TopicCommits(topic, topicId, List.of(commits));
    }

    private static Map<Integer, Errors> orderedErrors(Object... partitionsAndErrors) {
        Map<Integer, Errors> errors = new LinkedHashMap<>();
        for (int i = 0; i < partitionsAndErrors.length; i += 2) {
            errors.put((Integer) partitionsAndErrors[i], (Errors) partitionsAndErrors[i + 1]);
        }
        return errors;
    }

    /** A commit of the group {@code group} without member information, as a consumer without group management sends it. */
    private static Outcome commit(OffsetMetadataManagerTestContext context, Kind kind, TopicCommits... topics) {
        return commit(context, kind, GROUP, null, -1, topics);
    }

    private static Outcome commit(
        OffsetMetadataManagerTestContext context,
        Kind kind,
        String memberId,
        int generationIdOrMemberEpoch,
        TopicCommits... topics
    ) {
        return commit(context, kind, GROUP, memberId, generationIdOrMemberEpoch, topics);
    }

    private static Outcome commit(
        OffsetMetadataManagerTestContext context,
        Kind kind,
        String group,
        String memberId,
        int generationIdOrMemberEpoch,
        TopicCommits... topics
    ) {
        Map<String, Map<Integer, Errors>> errors = new LinkedHashMap<>();
        if (kind == Kind.PLAIN) {
            OffsetCommitRequestData request = new OffsetCommitRequestData()
                .setGroupId(group)
                .setGenerationIdOrMemberEpoch(generationIdOrMemberEpoch);
            if (memberId != null) {
                request.setMemberId(memberId);
            }
            for (TopicCommits topic : topics) {
                List<OffsetCommitRequestData.OffsetCommitRequestPartition> partitions = new ArrayList<>();
                topic.commits().forEach(commit -> partitions.add(new OffsetCommitRequestData.OffsetCommitRequestPartition()
                    .setPartitionIndex(commit.partition())
                    .setCommittedOffset(commit.offset())
                    .setCommittedMetadata(commit.metadata())));
                request.topics().add(new OffsetCommitRequestData.OffsetCommitRequestTopic()
                    .setName(topic.topic()).setTopicId(topic.topicId()).setPartitions(partitions));
            }
            CoordinatorResult<OffsetCommitResponseData, CoordinatorRecord> result = context.commitOffset(request);
            assertEquals(topics.length, result.response().topics().size());
            for (int i = 0; i < topics.length; i++) {
                OffsetCommitResponseData.OffsetCommitResponseTopic topicResponse = result.response().topics().get(i);
                assertEquals(topics[i].topic(), topicResponse.name());
                assertEquals(topics[i].topicId(), topicResponse.topicId());
                Map<Integer, Errors> topicErrors = errors.computeIfAbsent(topicResponse.name(), __ -> new LinkedHashMap<>());
                topicResponse.partitions().forEach(partition -> topicErrors.put(partition.partitionIndex(), Errors.forCode(partition.errorCode())));
                assertEquals(topics[i].commits().size(), topicResponse.partitions().size());
            }
            return new Outcome(errors, result.records());
        } else {
            TxnOffsetCommitRequestData request = new TxnOffsetCommitRequestData()
                .setGroupId(group)
                .setProducerId(PRODUCER_ID)
                .setGenerationIdOrMemberEpoch(generationIdOrMemberEpoch);
            if (memberId != null) {
                request.setMemberId(memberId);
            }
            for (TopicCommits topic : topics) {
                List<TxnOffsetCommitRequestData.TxnOffsetCommitRequestPartition> partitions = new ArrayList<>();
                topic.commits().forEach(commit -> partitions.add(new TxnOffsetCommitRequestData.TxnOffsetCommitRequestPartition()
                    .setPartitionIndex(commit.partition())
                    .setCommittedOffset(commit.offset())
                    .setCommittedMetadata(commit.metadata())));
                request.topics().add(new TxnOffsetCommitRequestData.TxnOffsetCommitRequestTopic()
                    .setName(topic.topic()).setTopicId(topic.topicId()).setPartitions(partitions));
            }
            CoordinatorResult<TxnOffsetCommitResponseData, CoordinatorRecord> result = context.commitTransactionalOffset(request);
            assertEquals(topics.length, result.response().topics().size());
            for (int i = 0; i < topics.length; i++) {
                TxnOffsetCommitResponseData.TxnOffsetCommitResponseTopic topicResponse = result.response().topics().get(i);
                assertEquals(topics[i].topic(), topicResponse.name());
                assertEquals(topics[i].topicId(), topicResponse.topicId());
                Map<Integer, Errors> topicErrors = errors.computeIfAbsent(topicResponse.name(), __ -> new LinkedHashMap<>());
                topicResponse.partitions().forEach(partition -> topicErrors.put(partition.partitionIndex(), Errors.forCode(partition.errorCode())));
                assertEquals(topics[i].commits().size(), topicResponse.partitions().size());
            }
            return new Outcome(errors, result.records());
        }
    }

    private static CoordinatorRecord offsetRecord(
        OffsetMetadataManagerTestContext context,
        String topic,
        Uuid topicId,
        int partition,
        long offset
    ) {
        return offsetRecord(context, topic, topicId, partition, offset, "");
    }

    private static CoordinatorRecord offsetRecord(
        OffsetMetadataManagerTestContext context,
        String topic,
        Uuid topicId,
        int partition,
        long offset,
        String metadata
    ) {
        return GroupCoordinatorRecordHelpers.newOffsetCommitRecord(GROUP, topic, partition,
            new OffsetAndMetadata(offset, OptionalInt.empty(), metadata, context.time.milliseconds(), OptionalLong.empty(), topicId));
    }

    private static OffsetFetchResponseData.OffsetFetchResponsePartitions fetchedPartition(
        int partition,
        long offset,
        int leaderEpoch,
        String metadata
    ) {
        return new OffsetFetchResponseData.OffsetFetchResponsePartitions()
            .setPartitionIndex(partition)
            .setCommittedOffset(offset)
            .setCommittedLeaderEpoch(leaderEpoch)
            .setMetadata(metadata);
    }
}
