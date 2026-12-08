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

package org.apache.kafka.metadata;

import org.apache.kafka.common.DirectoryId;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.image.writer.ImageWriterOptions;
import org.apache.kafka.image.writer.UnwritableMetadataException;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.common.MetadataVersion;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.apache.kafka.metadata.LeaderConstants.NO_LEADER;
import static org.apache.kafka.metadata.LeaderConstants.NO_LEADER_CHANGE;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;


@Timeout(40)
public class PartitionRegistrationTest {
    @Test
    public void testElectionWasUnclean() {
        assertFalse(PartitionRegistration.electionWasUnclean(LeaderRecoveryState.RECOVERED.value()));
        assertTrue(PartitionRegistration.electionWasUnclean(LeaderRecoveryState.RECOVERING.value()));
    }

    @Test
    public void testPartitionControlInfoMergeAndDiff() {
        PartitionRegistration a = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(0).setPartitionEpoch(0).build();
        PartitionRegistration b = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{3}).setLeader(3).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(1).setPartitionEpoch(1).build();
        PartitionRegistration c = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1}).setLastKnownElr(new int[]{3}).setElr(new int[]{2}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(0).setPartitionEpoch(1).build();
        assertEquals(b, a.merge(new PartitionChangeRecord().
            setLeader(3).setIsr(List.of(3))));
        assertEquals("isr: [1, 2] -> [3], leader: 1 -> 3, leaderEpoch: 0 -> 1, partitionEpoch: 0 -> 1",
            b.diff(a));
        assertEquals("isr: [1, 2] -> [1], elr: [] -> [2], lastKnownElr: [] -> [3], partitionEpoch: 0 -> 1",
            c.diff(a));
    }

    @Test
    public void testRecordRoundTrip() {
        PartitionRegistration registrationA = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).
            setDirectories(DirectoryId.migratingArray(3)).
            setIsr(new int[]{1, 2}).setRemovingReplicas(new int[]{1}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(0).setPartitionEpoch(0).build();
        Uuid topicId = Uuid.fromString("OGdAI5nxT_m-ds3rJMqPLA");
        int partitionId = 4;
        ApiMessageAndVersion record = registrationA.toRecord(topicId, partitionId,
            new ImageWriterOptions.Builder(MetadataVersion.IBP_3_7_IV0).build()); // highest MV for PartitionRecord v0
        PartitionRegistration registrationB =
            new PartitionRegistration((PartitionRecord) record.message());
        assertEquals(registrationA, registrationB);
    }

    @Test
    public void testMergePartitionChangeRecordWithReassignmentData() {
        Uuid dir1 = Uuid.fromString("FbRuu7CeQtq5YFreEzg16g");
        Uuid dir2 = Uuid.fromString("4rtHTelWSSStAFMODOg3cQ");
        Uuid dir3 = Uuid.fromString("Id1WXzHURROilVxZWJNZlw");
        PartitionRegistration partition0 = new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3}).
            setDirectories(new Uuid[]{dir1, dir2, dir3}).
            setIsr(new int[] {1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(200).build();
        PartitionRegistration partition1 = partition0.merge(new PartitionChangeRecord().
            setRemovingReplicas(List.of(3)).
            setAddingReplicas(List.of(4)).
            setReplicas(List.of(1, 2, 3, 4)).
            setDirectories(List.of(dir1, dir2, dir3, DirectoryId.UNASSIGNED)));
        assertEquals(new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3, 4}).
            setDirectories(new Uuid[]{dir1, dir2, dir3, DirectoryId.UNASSIGNED}).
            setIsr(new int[] {1, 2, 3}).setRemovingReplicas(new int[] {3}).setAddingReplicas(new int[] {4}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(201).build(), partition1);
        PartitionRegistration partition2 = partition1.merge(new PartitionChangeRecord().
            setIsr(List.of(1, 2, 4)).
            setRemovingReplicas(List.of()).
            setAddingReplicas(List.of()).
            setReplicas(List.of(1, 2, 4)).
            setDirectories(List.of(dir1, dir2, DirectoryId.UNASSIGNED)));
        assertEquals(new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 4}).
            setDirectories(new Uuid[]{dir1, dir2, DirectoryId.UNASSIGNED}).
            setIsr(new int[] {1, 2, 4}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(202).build(), partition2);
    }

    private static PartitionRegistration leaderEpochTestPartition() {
        return new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3}).
            setDirectories(DirectoryId.migratingArray(3)).
            setIsr(new int[] {1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(100).setPartitionEpoch(200).build();
    }

    @Test
    public void testMergeDerivesLeaderEpochWhenRecordDoesNotSetIt() {
        PartitionRegistration partition = leaderEpochTestPartition();

        PartitionRegistration leaderChanged = partition.merge(new PartitionChangeRecord().setLeader(2));
        assertEquals(2, leaderChanged.leader);
        assertEquals(101, leaderChanged.leaderEpoch);

        PartitionRegistration leaderUnchanged = partition.merge(new PartitionChangeRecord().setIsr(List.of(1, 2)));
        assertEquals(1, leaderUnchanged.leader);
        assertEquals(100, leaderUnchanged.leaderEpoch);
    }

    @Test
    public void testMergeUsesLeaderEpochFromRecord() {
        PartitionRegistration partition = leaderEpochTestPartition();

        PartitionRegistration merged = partition.merge(new PartitionChangeRecord().setLeader(2).setLeaderEpoch(150));
        assertEquals(2, merged.leader);
        assertEquals(150, merged.leaderEpoch);
        assertEquals(201, merged.partitionEpoch);
    }

    @Test
    public void testMergeLeaderEpochChangeWithoutLeaderChange() {
        PartitionRegistration partition = leaderEpochTestPartition();

        PartitionRegistration merged = partition.merge(new PartitionChangeRecord().setLeaderEpoch(101));
        assertEquals(1, merged.leader);
        assertEquals(101, merged.leaderEpoch);
        assertEquals(201, merged.partitionEpoch);
    }

    @Test
    public void testPartitionChangeRecordLeaderEpochVersioning() {
        PartitionChangeRecord withEpoch = new PartitionChangeRecord().
            setTopicId(Uuid.fromString("FbRuu7CeQtq5YFreEzg16g")).setLeader(2).setLeaderEpoch(101);

        // Version 3 carries the leader epoch.
        assertEquals(101, roundTrip(withEpoch, (short) 3).leaderEpoch());

        // Older versions cannot carry the leader epoch, so the controller must not set it.
        assertThrows(UnsupportedVersionException.class, () -> roundTrip(withEpoch, (short) 2));

        // A version 2 record read by a newer node has no leader epoch, so it is derived from the leader change.
        PartitionChangeRecord withoutEpoch = roundTrip(new PartitionChangeRecord().
            setTopicId(withEpoch.topicId()).setLeader(2), (short) 2);
        assertEquals(-1, withoutEpoch.leaderEpoch());
        assertEquals(101, leaderEpochTestPartition().merge(withoutEpoch).leaderEpoch);

        PartitionRegistration noLeaderChange = leaderEpochTestPartition().merge(roundTrip(new PartitionChangeRecord().
            setTopicId(withEpoch.topicId()).setLeader(NO_LEADER_CHANGE), (short) 2));
        assertEquals(1, noLeaderChange.leader);
        assertEquals(100, noLeaderChange.leaderEpoch);

        PartitionRegistration noLeader = leaderEpochTestPartition().merge(roundTrip(new PartitionChangeRecord().
            setTopicId(withEpoch.topicId()).setLeader(NO_LEADER), (short) 2));
        assertEquals(NO_LEADER, noLeader.leader);
        assertEquals(101, noLeader.leaderEpoch);
    }

    private static PartitionChangeRecord roundTrip(PartitionChangeRecord record, short version) {
        ObjectSerializationCache cache = new ObjectSerializationCache();
        ByteBuffer buffer = ByteBuffer.allocate(record.size(cache, version));
        record.write(new ByteBufferAccessor(buffer), cache, version);
        buffer.flip();
        return new PartitionChangeRecord(new ByteBufferAccessor(buffer), version);
    }

    @Test
    public void testBuilderThrowsIllegalStateExceptionWhenMissingReplicas() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder();
        IllegalStateException exception = assertThrows(IllegalStateException.class, builder::build);
        assertEquals("You must set replicas.", exception.getMessage());
    }

    @Test
    public void testBuilderThrowsIllegalStateExceptionWhenMissingIsr() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0}).setDirectories(new Uuid[]{DirectoryId.UNASSIGNED});
        IllegalStateException exception = assertThrows(IllegalStateException.class, builder::build);
        assertEquals("You must set isr.", exception.getMessage());
    }

    @Test
    public void testBuilderThrowsIllegalStateExceptionWhenMissingLeader() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0}).
            setDirectories(new Uuid[]{DirectoryId.LOST}).
            setIsr(new int[]{0}).
            setRemovingReplicas(new int[]{0}).
            setAddingReplicas(new int[]{0});

        IllegalStateException exception = assertThrows(IllegalStateException.class, builder::build);
        assertEquals("You must set leader.", exception.getMessage());
    }

    @Test
    public void testBuilderThrowsIllegalStateExceptionWhenMissingLeaderRecoveryState() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0}).
            setDirectories(new Uuid[]{DirectoryId.MIGRATING}).
            setIsr(new int[]{0}).
            setRemovingReplicas(new int[]{0}).
            setAddingReplicas(new int[]{0}).
            setLeader(0);
        IllegalStateException exception = assertThrows(IllegalStateException.class, builder::build);
        assertEquals("You must set leader recovery state.", exception.getMessage());
    }

    @Test
    public void testBuilderThrowsIllegalStateExceptionWhenMissingLeaderEpoch() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0}).
            setDirectories(new Uuid[]{Uuid.fromString("OP4I696sRmCPanlNidxJYw")}).
            setIsr(new int[]{0}).
            setRemovingReplicas(new int[]{0}).
            setAddingReplicas(new int[]{0}).
            setLeader(0).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED);
        IllegalStateException exception = assertThrows(IllegalStateException.class, builder::build);
        assertEquals("You must set leader epoch.", exception.getMessage());
    }

    @Test
    public void testBuilderThrowsIllegalStateExceptionWhenMissingPartitionEpoch() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0}).
            setDirectories(DirectoryId.migratingArray(1)).
            setIsr(new int[]{0}).
            setRemovingReplicas(new int[]{0}).
            setAddingReplicas(new int[]{0}).
            setLeader(0).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0);
        IllegalStateException exception = assertThrows(IllegalStateException.class, builder::build);
        assertEquals("You must set partition epoch.", exception.getMessage());
    }

    @Test
    public void testBuilderSuccess() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0, 1, 2}).
            setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{0, 1}).
            setElr(new int[]{2}).
            setLastKnownElr(new int[]{0, 1, 2}).
            setRemovingReplicas(new int[]{0}).
            setAddingReplicas(new int[]{1}).
            setLeader(0).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).
            setPartitionEpoch(0);
        PartitionRegistration partitionRegistration = builder.build();
        assertEquals(Replicas.toList(new int[]{0, 1, 2}), Replicas.toList(partitionRegistration.replicas));
        assertEquals(Replicas.toList(new int[]{0, 1}), Replicas.toList(partitionRegistration.isr));
        assertEquals(Replicas.toList(new int[]{2}), Replicas.toList(partitionRegistration.elr));
        assertEquals(Replicas.toList(new int[]{0, 1, 2}), Replicas.toList(partitionRegistration.lastKnownElr));
        assertEquals(Replicas.toList(new int[]{0}), Replicas.toList(partitionRegistration.removingReplicas));
        assertEquals(Replicas.toList(new int[]{1}), Replicas.toList(partitionRegistration.addingReplicas));
        assertEquals(0, partitionRegistration.leader);
        assertEquals(LeaderRecoveryState.RECOVERED, partitionRegistration.leaderRecoveryState);
        assertEquals(0, partitionRegistration.leaderEpoch);
        assertEquals(0, partitionRegistration.partitionEpoch);
    }

    @Test
    public void testBuilderSetsDefaultAddingAndRemovingReplicas() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0, 1}).
            setDirectories(DirectoryId.migratingArray(2)).
            setIsr(new int[]{0, 1}).
            setLeader(0).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).
            setPartitionEpoch(0);
        PartitionRegistration partitionRegistration = builder.build();
        assertEquals(Replicas.toList(Replicas.NONE), Replicas.toList(partitionRegistration.removingReplicas));
        assertEquals(Replicas.toList(Replicas.NONE), Replicas.toList(partitionRegistration.addingReplicas));
    }

    private static Stream<Arguments> metadataVersionsForTestPartitionRegistration() {
        return Stream.of(
            MetadataVersion.IBP_3_7_IV1,
            MetadataVersion.IBP_3_7_IV2,
            MetadataVersion.IBP_4_0_IV1
        ).map(Arguments::of);
    }

    @ParameterizedTest
    @MethodSource("metadataVersionsForTestPartitionRegistration")
    public void testPartitionRegistrationToRecord(MetadataVersion metadataVersion) {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0, 1, 2, 3, 4}).
            setDirectories(new Uuid[]{
                DirectoryId.UNASSIGNED,
                Uuid.fromString("KBJBm9GVRAG9Ffe25odmmg"),
                DirectoryId.LOST,
                Uuid.fromString("7DZNT5qBS7yFF7VMMHS7kw"),
                Uuid.fromString("cJGPUZsMSEqbidOLYLOIXg")
            }).
            setIsr(new int[]{0, 1}).
            setLeader(0).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).
            setPartitionEpoch(0).
            setElr(new int[]{2, 3}).
            setLastKnownElr(new int[]{4});
        PartitionRegistration partitionRegistration = builder.build();
        Uuid topicID = Uuid.randomUuid();
        PartitionRecord expectRecord = new PartitionRecord().
            setTopicId(topicID).
            setPartitionId(0).
            setReplicas(List.of(0, 1, 2, 3, 4)).
            setIsr(List.of(0, 1)).
            setLeader(0).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED.value()).
            setLeaderEpoch(0).
            setPartitionEpoch(0);
        if (metadataVersion.isElrSupported()) {
            expectRecord.
                setEligibleLeaderReplicas(List.of(2, 3)).
                setLastKnownElr(List.of(4));
        }
        if (metadataVersion.isDirectoryAssignmentSupported()) {
            expectRecord.setDirectories(List.of(
                    DirectoryId.UNASSIGNED,
                    Uuid.fromString("KBJBm9GVRAG9Ffe25odmmg"),
                    DirectoryId.LOST,
                    Uuid.fromString("7DZNT5qBS7yFF7VMMHS7kw"),
                    Uuid.fromString("cJGPUZsMSEqbidOLYLOIXg")
            ));
        }
        List<UnwritableMetadataException> exceptions = new ArrayList<>();
        ImageWriterOptions options = new ImageWriterOptions.Builder(metadataVersion).
                setEligibleLeaderReplicasEnabled(metadataVersion.isElrSupported()).
                setLossHandler(exceptions::add).
                build();
        assertEquals(new ApiMessageAndVersion(expectRecord, metadataVersion.partitionRecordVersion()),
            partitionRegistration.toRecord(topicID, 0, options));
        if (!metadataVersion.isDirectoryAssignmentSupported()) {
            assertTrue(exceptions.stream().
                    anyMatch(e -> e.getMessage().contains("the directory assignment state of one or more replicas")));
        }
        assertEquals(Replicas.toList(Replicas.NONE), Replicas.toList(partitionRegistration.addingReplicas));
    }

    @Test
    public void testPartitionRegistrationToRecord_ElrShouldBeNullIfEmpty() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0, 1, 2, 3, 4}).
            setDirectories(DirectoryId.migratingArray(5)).
            setIsr(new int[]{0, 1}).
            setLeader(0).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).
            setPartitionEpoch(0);
        PartitionRegistration partitionRegistration = builder.build();
        Uuid topicID = Uuid.randomUuid();
        PartitionRecord expectRecord = new PartitionRecord().
            setTopicId(topicID).
            setPartitionId(0).
            setReplicas(List.of(0, 1, 2, 3, 4)).
            setIsr(List.of(0, 1)).
            setLeader(0).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED.value()).
            setLeaderEpoch(0).
            setDirectories(List.of(DirectoryId.migratingArray(5))).
            setPartitionEpoch(0);
        List<UnwritableMetadataException> exceptions = new ArrayList<>();
        ImageWriterOptions options = new ImageWriterOptions.Builder(MetadataVersion.IBP_4_0_IV1).
            setLossHandler(exceptions::add).
            build();
        assertEquals(new ApiMessageAndVersion(expectRecord, (short) 2), partitionRegistration.toRecord(topicID, 0, options));
        assertEquals(Replicas.toList(Replicas.NONE), Replicas.toList(partitionRegistration.addingReplicas));
        assertTrue(exceptions.isEmpty());
    }

    @Test
    public void testConsistentEqualsAndHashCode() {
        List<PartitionRegistration> samples = List.of(
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3}).setIsr(new int[] {1, 2, 3}).
                setDirectories(new Uuid[]{Uuid.fromString("HyTsxr8hT6Gq5heZMA2Bug"), Uuid.fromString("ePwTiSgFRvaKRBaUX3EcZQ"), Uuid.fromString("F3zwSDR1QWGKNNLMowVoYg")}).
                setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(200).setElr(new int[] {1, 2, 3}).build(),
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3}).setIsr(new int[] {1, 2, 3}).
                setDirectories(new Uuid[]{Uuid.fromString("94alcrMLQ6GOV8EHfAxJnA"), Uuid.fromString("LlD2QCA5RpalzKwPsUTGpw"), Uuid.fromString("Ahfjx9j5SIKpmz48pTLFRg")}).
                setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(101).setPartitionEpoch(200).setLastKnownElr(new int[] {1, 2}).build(),
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3}).setIsr(new int[] {1, 2, 3}).
                setDirectories(new Uuid[]{Uuid.fromString("KcXLjTpYSPGjM20DjHd5rA"), Uuid.fromString("NXiBSMNHSvWqvz3qM8a6Vg"), Uuid.fromString("yWinzh1DRD25nHuXUxLfBQ")}).
                setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(201).setElr(new int[] {1, 2}).setLastKnownElr(new int[] {1, 2}).build(),
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3}).setIsr(new int[] {1, 2, 3}).
                setDirectories(new Uuid[]{Uuid.fromString("9bDLWtoRRaKUToKixl3NUg"), Uuid.fromString("nLJMwhSUTEOU7DEI0U2GOw"), Uuid.fromString("ULAltTBAQlG2peJh9DZZrw")}).
                setLeader(2).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(200).setLastKnownElr(new int[] {1, 2}).build(),
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3}).setIsr(new int[] {1}).
                setDirectories(new Uuid[]{Uuid.fromString("kWM0QcMoRg6BHc7sdVsjZg"), Uuid.fromString("84F4VbPGTRWewKhlCYctbQ"), Uuid.fromString("W505iUM0S6a5Ds83d1WjcQ")}).
                setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERING).setLeaderEpoch(100).setPartitionEpoch(200).build(),
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3, 4, 5, 6}).setIsr(new int[] {1, 2, 3}).setRemovingReplicas(new int[] {4, 5, 6}).setAddingReplicas(new int[] {1, 2, 3}).
                setDirectories(DirectoryId.unassignedArray(6)).
                setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(200).setElr(new int[] {1, 2, 3}).build(),
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3, 4, 5, 6}).setIsr(new int[] {1, 2, 3}).setRemovingReplicas(new int[] {1, 2, 3}).setAddingReplicas(new int[] {4, 5, 6}).
                setDirectories(DirectoryId.migratingArray(6)).
                setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(200).setLastKnownElr(new int[] {1, 2}).build(),
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3, 4, 5, 6}).setIsr(new int[] {1, 2, 3}).setRemovingReplicas(new int[] {1, 3}).
                setDirectories(DirectoryId.unassignedArray(6)).
                setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(200).setElr(new int[] {1, 2, 3}).build(),
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3, 4, 5, 6}).setIsr(new int[] {1, 2, 3}).setAddingReplicas(new int[] {4, 5, 6}).
                setDirectories(DirectoryId.migratingArray(6)).
                setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(200).setElr(new int[] {2, 3}).setLastKnownElr(new int[] {1, 2}).build()
        );

        for (PartitionRegistration a : samples) {
            for (PartitionRegistration b : samples) {
                if (a.equals(b)) {
                    assertEquals(a.hashCode(), b.hashCode(), "a=" + a + "\nb=" + b);
                }
                if (a.hashCode() != b.hashCode()) {
                    assertNotEquals(a, b, "a=" + a + "\nb=" + b);
                }
            }
        }
    }

    @Test
    public void testDirectories() {
        PartitionRegistration partitionRegistration = new PartitionRegistration.Builder().
                setReplicas(new int[] {3, 2, 1}).
                setDirectories(new Uuid[]{
                        Uuid.fromString("FbRuu7CeQtq5YFreEzg16g"),
                        Uuid.fromString("4rtHTelWSSStAFMODOg3cQ"),
                        Uuid.fromString("Id1WXzHURROilVxZWJNZlw")
                }).
                setIsr(new int[] {1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
                setLeaderEpoch(100).setPartitionEpoch(200).build();
        assertEquals(Uuid.fromString("Id1WXzHURROilVxZWJNZlw"), partitionRegistration.directory(1));
        assertEquals(Uuid.fromString("4rtHTelWSSStAFMODOg3cQ"), partitionRegistration.directory(2));
        assertEquals(Uuid.fromString("FbRuu7CeQtq5YFreEzg16g"), partitionRegistration.directory(3));
        assertThrows(IllegalArgumentException.class, () -> partitionRegistration.directory(4));
    }

    @Test
    public void testMigratingRecordDirectories() {
        PartitionRecord record = new PartitionRecord().
                setTopicId(Uuid.fromString("ONlQ7DDzQtGESsG499UDQg")).
                setPartitionId(0).
                setReplicas(List.of(0, 1)).
                setIsr(List.of(0, 1)).
                setLeader(0).
                setLeaderRecoveryState(LeaderRecoveryState.RECOVERED.value()).
                setLeaderEpoch(0).
                setPartitionEpoch(0);
        PartitionRegistration registration = new PartitionRegistration(record);
        assertArrayEquals(new Uuid[]{DirectoryId.MIGRATING, DirectoryId.MIGRATING}, registration.directories);
    }

    private static PartitionRegistration.Builder recreatedBuilder() {
        return new PartitionRegistration.Builder().
            setReplicas(new int[] {1, 2, 3}).
            setDirectories(DirectoryId.migratingArray(3)).
            setIsr(new int[] {1, 2}).
            setLeader(1).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(8).
            setPartitionEpoch(0);
    }

    @Test
    public void testStartLeaderEpochAndStartOffsetDefaultToZero() {
        PartitionRegistration registration = recreatedBuilder().build();
        assertEquals(0, registration.startLeaderEpoch);
        assertEquals(0L, registration.startOffset);
        assertEquals(0, new PartitionRegistration(new PartitionRecord().
            setReplicas(List.of(0)).setIsr(List.of(0)).setLeader(0)).startLeaderEpoch);
        assertEquals(0L, new PartitionRegistration(new PartitionRecord().
            setReplicas(List.of(0)).setIsr(List.of(0)).setLeader(0)).startOffset);
    }

    @Test
    public void testRecreatedPartitionRecordRoundTrip() {
        PartitionRegistration registration = recreatedBuilder().setStartLeaderEpoch(8).setStartOffset(12345L).build();
        assertEquals(8, registration.startLeaderEpoch);
        assertEquals(12345L, registration.startOffset);
        Uuid topicId = Uuid.fromString("OGdAI5nxT_m-ds3rJMqPLA");

        ApiMessageAndVersion record = registration.toRecord(topicId, 4,
            new ImageWriterOptions.Builder(MetadataVersion.IBP_4_5_IV2).build());
        assertEquals(3, record.version());
        PartitionRecord partitionRecord = (PartitionRecord) record.message();
        assertEquals(8, partitionRecord.startLeaderEpoch());
        assertEquals(12345L, partitionRecord.startOffset());
        assertEquals(registration, new PartitionRegistration(partitionRecord));

        // The record survives serialization at the version that it was written with.
        ObjectSerializationCache cache = new ObjectSerializationCache();
        ByteBuffer buffer = ByteBuffer.allocate(partitionRecord.size(cache, record.version()));
        partitionRecord.write(new ByteBufferAccessor(buffer), cache, record.version());
        buffer.flip();
        assertEquals(registration, new PartitionRegistration(new PartitionRecord(new ByteBufferAccessor(buffer), record.version())));
    }

    @Test
    public void testPartitionRecordVersionThreeWithoutAStart() {
        PartitionRegistration registration = recreatedBuilder().build();
        ApiMessageAndVersion record = registration.toRecord(Uuid.fromString("OGdAI5nxT_m-ds3rJMqPLA"), 4,
            new ImageWriterOptions.Builder(MetadataVersion.IBP_4_5_IV2).build());
        assertEquals(3, record.version());
        assertEquals(0, ((PartitionRecord) record.message()).startLeaderEpoch());
        assertEquals(0L, ((PartitionRecord) record.message()).startOffset());
        assertEquals(registration, new PartitionRegistration((PartitionRecord) record.message()));
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class, names = {"IBP_3_7_IV0", "IBP_4_0_IV1", "IBP_4_4_IV2", "IBP_4_5_IV1", "IBP_4_5_IV2"})
    public void testStartOfARecreatedPartitionNeedsTheMetadataVersionThatSupportsDeletion(MetadataVersion metadataVersion) {
        PartitionRegistration registration = recreatedBuilder().setStartLeaderEpoch(8).setStartOffset(12345L).build();
        List<UnwritableMetadataException> exceptions = new ArrayList<>();
        ImageWriterOptions options = new ImageWriterOptions.Builder(metadataVersion).
            setEligibleLeaderReplicasEnabled(metadataVersion.isElrSupported()).
            setLossHandler(exceptions::add).
            build();
        ApiMessageAndVersion record = registration.toRecord(Uuid.fromString("OGdAI5nxT_m-ds3rJMqPLA"), 4, options);
        PartitionRecord partitionRecord = (PartitionRecord) record.message();
        assertEquals(metadataVersion.partitionRecordVersion(), record.version());
        if (metadataVersion.isDeletePartitionsSupported()) {
            assertEquals(3, record.version());
            assertEquals(8, partitionRecord.startLeaderEpoch());
            assertEquals(12345L, partitionRecord.startOffset());
            assertTrue(exceptions.isEmpty());
        } else {
            // The start cannot be represented: the loss is reported, and the record is writable at its version.
            assertTrue(record.version() < 3);
            assertEquals(0, partitionRecord.startLeaderEpoch());
            assertEquals(0L, partitionRecord.startOffset());
            assertEquals(1, exceptions.size());
            assertEquals("the start leader epoch and start offset of one or more recreated partitions", exceptions.get(0).loss());
            assertEquals(metadataVersion, exceptions.get(0).metadataVersion());
            partitionRecord.size(new ObjectSerializationCache(), record.version());
        }
    }

    @Test
    public void testStartOfARecreatedPartitionCannotBeDroppedSilently() {
        PartitionRegistration registration = recreatedBuilder().setStartLeaderEpoch(8).setStartOffset(12345L).build();
        assertThrows(UnwritableMetadataException.class, () -> registration.toRecord(
            Uuid.fromString("OGdAI5nxT_m-ds3rJMqPLA"), 4, new ImageWriterOptions.Builder(MetadataVersion.IBP_4_5_IV1).build()));
        // Either of the two values alone marks a recreated partition.
        assertThrows(UnwritableMetadataException.class, () -> recreatedBuilder().setStartLeaderEpoch(8).build().toRecord(
            Uuid.fromString("OGdAI5nxT_m-ds3rJMqPLA"), 4, new ImageWriterOptions.Builder(MetadataVersion.IBP_4_5_IV1).build()));
        assertThrows(UnwritableMetadataException.class, () -> recreatedBuilder().setStartOffset(1L).build().toRecord(
            Uuid.fromString("OGdAI5nxT_m-ds3rJMqPLA"), 4, new ImageWriterOptions.Builder(MetadataVersion.IBP_4_5_IV1).build()));
    }

    @Test
    public void testPartitionChangeKeepsTheStartOfARecreatedPartition() {
        PartitionRegistration registration = recreatedBuilder().setStartLeaderEpoch(8).setStartOffset(12345L).build();
        // Leader changes, ISR changes and reassignments move the epochs and never the start.
        PartitionRegistration changed = registration.
            merge(new PartitionChangeRecord().setLeader(2).setIsr(List.of(2))).
            merge(new PartitionChangeRecord().setIsr(List.of(2, 1))).
            merge(new PartitionChangeRecord().setReplicas(List.of(1, 2, 3, 4)).setAddingReplicas(List.of(4)).
                setDirectories(List.of(DirectoryId.UNASSIGNED, DirectoryId.UNASSIGNED, DirectoryId.UNASSIGNED, DirectoryId.UNASSIGNED)));
        assertEquals(9, changed.leaderEpoch);
        assertEquals(3, changed.partitionEpoch);
        assertEquals(8, changed.startLeaderEpoch);
        assertEquals(12345L, changed.startOffset);
        assertTrue(changed.leaderEpoch >= changed.startLeaderEpoch);
    }

    @Test
    public void testStartIsPartOfEqualsHashCodeAndToString() {
        PartitionRegistration plain = recreatedBuilder().build();
        PartitionRegistration recreated = recreatedBuilder().setStartLeaderEpoch(8).setStartOffset(12345L).build();
        PartitionRegistration otherEpoch = recreatedBuilder().setStartLeaderEpoch(7).setStartOffset(12345L).build();
        PartitionRegistration otherOffset = recreatedBuilder().setStartLeaderEpoch(8).setStartOffset(12346L).build();
        assertNotEquals(plain, recreated);
        assertNotEquals(recreated, otherEpoch);
        assertNotEquals(recreated, otherOffset);
        assertEquals(recreated, recreatedBuilder().setStartLeaderEpoch(8).setStartOffset(12345L).build());
        assertEquals(recreated.hashCode(), recreatedBuilder().setStartLeaderEpoch(8).setStartOffset(12345L).build().hashCode());
        assertNotEquals(plain.hashCode(), recreated.hashCode());

        // A partition that was never removed prints as it always did.
        assertFalse(plain.toString().contains("startLeaderEpoch"));
        assertFalse(plain.toString().contains("startOffset"));
        assertTrue(recreated.toString().contains("startLeaderEpoch=8"));
        assertTrue(recreated.toString().contains("startOffset=12345"));
    }
}
