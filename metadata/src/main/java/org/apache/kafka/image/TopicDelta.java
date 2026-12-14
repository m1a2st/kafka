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

package org.apache.kafka.image;

import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.metadata.MirrorTopicStateChangeRecord;
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RemovePartitionRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.metadata.PartitionDrain;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.RemovedPartition;
import org.apache.kafka.metadata.Replicas;
import org.apache.kafka.server.mirror.MirrorPartitionState;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Represents changes to a topic in the metadata image.
 */
public final class TopicDelta {
    private final TopicImage image;
    private final Map<Integer, PartitionRegistration> partitionChanges = new HashMap<>();
    private final Set<Integer> removedPartitions = new HashSet<>();
    private final Map<Integer, PartitionRegistration> removedPartitionRegistrations = new HashMap<>();
    private final Map<Integer, Long> removedPartitionFinalOffsets = new HashMap<>();
    private final Set<Integer> resumedPartitions = new HashSet<>();
    private final Set<Integer> recreatedPartitions = new HashSet<>();
    /**
     * The drain state of the partitions for which this delta replayed a drain record that is not a cancellation.
     */
    private final Map<Integer, PartitionDrain> drainChanges = new HashMap<>();
    /**
     * Where each removed partition ID ended, for the IDs that have not been created again.
     */
    private final Map<Integer, RemovedPartition> removedPartitionEntries;
    private boolean fromSnapshot = false;
    private final Map<Integer, Integer> partitionToUncleanLeaderElectionCount = new HashMap<>();
    private final Map<Integer, Integer> partitionToElrElectionCount = new HashMap<>();

    private boolean mirrorRecordReplayed;
    private TopicImage.Mirror mirror;

    /**
     * The topic image in the parent {@code TopicsImage} before this delta is applied. Used to detect mirror
     * association changes; see {@link #localChanges(int)}.
     *
     * <p>This is usually the same as {@code image}. It differs when a TopicRecord is replayed into a
     * {@code TopicsDelta}, for example when replaying a snapshot: the delta is created around a fresh, unmirrored
     * image, while the topic may have been associated with a mirror in the parent image.</p>
     */
    private final TopicImage prevImage;

    public TopicDelta(TopicImage image) {
        this(image, image);
    }

    public TopicDelta(TopicImage image, TopicImage prevImage) {
        this.image = image;
        this.prevImage = prevImage;
        this.removedPartitionEntries = new HashMap<>(image.removedPartitions());
    }

    /**
     * The delta for a topic that a TopicRecord creates, or that a snapshot describes from scratch.
     *
     * @param prevImage The image of the topic in the parent {@code TopicsImage}, or null if it has none.
     */
    static TopicDelta fromRecord(TopicRecord record, TopicImage prevImage) {
        Map<Integer, RemovedPartition> removed = new HashMap<>();
        for (TopicRecord.RemovedPartition entry : record.removedPartitions()) {
            removed.put(entry.partitionId(), new RemovedPartition(entry.finalOffset(), entry.finalLeaderEpoch()));
        }
        return new TopicDelta(
            new TopicImage(record.name(), record.topicId(), Map.of(), Map.of(), removed),
            prevImage);
    }

    public TopicImage image() {
        return image;
    }

    public Map<Integer, PartitionRegistration> partitionChanges() {
        return partitionChanges;
    }

    public Set<Integer> removedPartitions() {
        return removedPartitions;
    }

    /**
     * Partition IDs that are present in both the previous and the new image but were removed and created again
     * in between, either explicitly within this delta or between the previous image and a loaded snapshot.
     * State kept for the removed data, such as the local replica, must be discarded rather than carried over.
     */
    public Set<Integer> recreatedPartitions() {
        return recreatedPartitions;
    }

    /**
     * Returns the registration immediately before an explicit removal, including the removal that preceded the
     * recreation of an ID, or null for a snapshot omission.
     */
    public PartitionRegistration partitionBeforeRemoval(int partitionId) {
        return removedPartitionRegistrations.get(partitionId);
    }

    /**
     * Returns the final offset of a partition that this delta removed, including a partition whose ID was
     * created again afterwards, or null if the delta holds no final offset for the ID. For a snapshot omission
     * the offset comes from the list of removed partitions, and is unknown once the ID has been created again.
     */
    public Long removedPartitionFinalOffset(int partitionId) {
        return removedPartitionFinalOffsets.get(partitionId);
    }

    public void replay(RemovePartitionRecord record) {
        int partitionId = record.partitionId();
        PartitionRegistration previous = partitionChanges.getOrDefault(partitionId, image.partitions().get(partitionId));
        if (previous != null) {
            removedPartitionRegistrations.put(partitionId, previous);
            // An ID that is created again continues after this partition: above its leader epochs, at its end.
            removedPartitionEntries.put(partitionId, new RemovedPartition(record.finalOffset(), previous.leaderEpoch));
            removedPartitionFinalOffsets.put(partitionId, record.finalOffset());
        }
        removePartition(partitionId);
    }

    private void removePartition(int partitionId) {
        partitionChanges.remove(partitionId);
        removedPartitions.add(partitionId);
        drainChanges.remove(partitionId);
        resumedPartitions.remove(partitionId);
        recreatedPartitions.remove(partitionId);
    }

    void finishSnapshot(TopicImage previousImage) {
        fromSnapshot = true;
        previousImage.partitions().forEach((partitionId, previous) -> {
            PartitionRegistration current = partitionChanges.get(partitionId);
            if (current == null) {
                // A snapshot cannot tell us who led this partition immediately before its removal. Where it
                // ended is known as long as the ID has not been created again.
                RemovedPartition removed = removedPartitionEntries.get(partitionId);
                if (removed != null) {
                    removedPartitionFinalOffsets.put(partitionId, removed.finalOffset());
                }
                removePartition(partitionId);
            } else if (current.startLeaderEpoch != previous.startLeaderEpoch) {
                // The snapshot skipped over the removal and recreation of this ID.
                recreatedPartitions.add(partitionId);
            }
        });
    }

    public void replay(PartitionDrainingRecord record) {
        int partitionId = record.partitionId();
        // Each record replaces the whole drain state of the partition.
        if (PartitionDrain.isDrain(record)) {
            drainChanges.put(partitionId, PartitionDrain.fromRecord(record));
            resumedPartitions.remove(partitionId);
        } else {
            drainChanges.remove(partitionId);
            resumedPartitions.add(partitionId);
        }
    }

    /**
     * The partitions for which this delta replayed a drain record that is not a cancellation.
     */
    public Set<Integer> drainingPartitions() {
        return drainChanges.keySet();
    }

    public Map<Integer, PartitionDrain> drainChanges() {
        return drainChanges;
    }

    /**
     * The partitions whose drain this delta cancelled.
     */
    public Set<Integer> resumedPartitions() {
        return resumedPartitions;
    }

    public Map<Integer, PartitionRegistration> newPartitions() {
        return partitionChanges
            .entrySet()
            .stream()
            .filter(entry -> !image.partitions().containsKey(entry.getKey()))
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    public String name() {
        return image.name();
    }

    public Uuid id() {
        return image.id();
    }

    public Map<Integer, Integer> partitionToElrElectionCount() {
        return partitionToElrElectionCount;
    }
    public Map<Integer, Integer> partitionToUncleanLeaderElectionCount() {
        return partitionToUncleanLeaderElectionCount;
    }

    public void replay(PartitionRecord record) {
        int partitionId = record.partitionId();
        // The ID exists again, so where it ended before now lives in its registration.
        removedPartitionEntries.remove(partitionId);
        PartitionRegistration imagePartition = image.partitions().get(partitionId);
        if (removedPartitions.remove(partitionId)) {
            // The ID was removed earlier in this delta and is now created again. Keep the removed registration
            // so that replicas which hold the removed data can be cleaned up.
            resumedPartitions.add(partitionId);
            if (imagePartition != null) {
                recreatedPartitions.add(partitionId);
            }
            partitionChanges.put(partitionId, new PartitionRegistration(record));
            return;
        }
        PartitionRegistration prevPartition = partitionChanges.get(partitionId);
        if (prevPartition == null) {
            prevPartition = imagePartition;
        }
        if (prevPartition != null) {
            updateElectionStats(partitionId, prevPartition, record.leader(), record.leaderRecoveryState());
        }
        if (imagePartition != null && imagePartition.startLeaderEpoch != record.startLeaderEpoch()) {
            recreatedPartitions.add(partitionId);
        }
        partitionChanges.put(record.partitionId(), new PartitionRegistration(record));
    }

    public void replay(PartitionChangeRecord record) {
        int partitionId = record.partitionId();
        PartitionRegistration prevPartition = partitionChanges.get(partitionId);
        if (prevPartition == null) {
            prevPartition = image.partitions().get(partitionId);
            if (prevPartition == null) {
                throw new RuntimeException("Unable to find partition " +
                    record.topicId() + ":" + partitionId);
            }
        }
        updateElectionStats(partitionId, prevPartition, record.leader(), record.leaderRecoveryState());
        partitionChanges.put(record.partitionId(), prevPartition.merge(record));
    }

    public void replay(MirrorTopicStateChangeRecord record) {
        if (record.mirrorName() == null && record.desiredState() != MirrorPartitionState.UNKNOWN.value()) {
            throw new IllegalArgumentException("desiredState must be UNKNOWN when mirrorName is null, got " + MirrorPartitionState.nameOf(record.desiredState()));
        }
        mirrorRecordReplayed = true;
        mirror = record.mirrorName() == null ?
            new TopicImage.UnboundMirror() :
            new TopicImage.BoundMirror(record.mirrorName(), MirrorPartitionState.fromValue(record.desiredState()));
    }

    /**
     * Returns the mirror state after this delta is applied, or {@link TopicImage.UnboundMirror} if the topic is not mirrored.
     */
    public TopicImage.Mirror mirror() {
        return mirrorRecordReplayed ? mirror : image.mirror();
    }

    /**
     * Returns the mirror topic state after this delta is applied if a mirror topic state change record was replayed,
     * or if the state differs from the state in the given image. Returns empty otherwise. A null image is treated as a
     * topic that is not associated with a mirror.
     *
     * <p>
     * A replayed record is reported even if it doesn't change the state, because the controller re-writes the current
     * state to make brokers re-process the mirror partitions (e.g. when recovering failed partitions).
     * </p>
     */
    public Optional<TopicImage.Mirror> mirrorTopicStateChange() {
        TopicImage.Mirror prevMirror = prevImage == null ? new TopicImage.UnboundMirror() : prevImage.mirror();
        TopicImage.Mirror newMirror = mirror();
        if (!mirrorRecordReplayed && prevMirror.equals(newMirror)) {
            return Optional.empty();
        }
        return Optional.of(newMirror);
    }

    private void updateElectionStats(int partitionId, PartitionRegistration prevPartition, int newLeader, byte newLeaderRecoveryState) {
        if (PartitionRegistration.electionWasUnclean(newLeaderRecoveryState)) {
            partitionToUncleanLeaderElectionCount.put(partitionId, partitionToUncleanLeaderElectionCount.getOrDefault(partitionId, 0) + 1);
        }
        if (Replicas.contains(prevPartition.elr, newLeader)) {
            partitionToElrElectionCount.put(partitionId, partitionToElrElectionCount.getOrDefault(partitionId, 0) + 1);
        }
    }

    public void replay() {
        // Some partitions are not added to the image yet, let's check the partitionChanges first.
        partitionChanges.forEach(this::maybeClearElr);

        image.partitions().forEach((partitionId, partition) -> {
            if (!partitionChanges.containsKey(partitionId)) {
                maybeClearElr(partitionId, partition);
            }
        });
    }

    void maybeClearElr(int partitionId, PartitionRegistration partition) {
        if (removedPartitions.contains(partitionId)) {
            return;
        }
        if (partition.elr.length != 0 || partition.lastKnownElr.length != 0) {
            partitionChanges.put(partitionId, partition.merge(
                new PartitionChangeRecord().
                    setPartitionId(partitionId).
                    setTopicId(image.id()).
                    setEligibleLeaderReplicas(List.of()).
                    setLastKnownElr(List.of())
            ));
        }
    }

    /**
     * The drain state of a retained partition after this delta, or null if it is not draining.
     */
    private PartitionDrain drainAfter(int partitionId) {
        if (removedPartitions.contains(partitionId) || resumedPartitions.contains(partitionId)) {
            return null;
        }
        PartitionDrain changed = drainChanges.get(partitionId);
        return changed != null ? changed : image.drains().get(partitionId);
    }

    public TopicImage apply() {
        Map<Integer, PartitionRegistration> newPartitions = new HashMap<>();
        for (Entry<Integer, PartitionRegistration> entry : image.partitions().entrySet()) {
            int partitionId = entry.getKey();
            if (removedPartitions.contains(partitionId)) {
                continue;
            }
            PartitionRegistration changedPartition = partitionChanges.get(partitionId);
            if (changedPartition == null) {
                newPartitions.put(partitionId, entry.getValue());
            } else {
                newPartitions.put(partitionId, changedPartition);
            }
        }
        for (Entry<Integer, PartitionRegistration> entry : partitionChanges.entrySet()) {
            if (!newPartitions.containsKey(entry.getKey()) && !removedPartitions.contains(entry.getKey())) {
                newPartitions.put(entry.getKey(), entry.getValue());
            }
        }
        Map<Integer, PartitionDrain> newDrains = new HashMap<>(image.drains());
        newDrains.putAll(drainChanges);
        newDrains.keySet().removeAll(resumedPartitions);
        newDrains.keySet().removeAll(removedPartitions);
        return new TopicImage(image.name(), image.id(), mirror(), newPartitions, newDrains, removedPartitionEntries);
    }

    /**
     * Find the partitions that have change based on the replica given.
     * <p>
     * The changes identified are:
     * <ul>
     *   <li>deletes: partitions for which the broker is not a replica anymore</li>
     *   <li>electedLeaders: partitions for which the broker is now a leader (leader epoch bump on the leader)</li>
     *   <li>leaders: partitions for which the isr or replicas change if the broker is a leader (partition epoch bump on the leader)</li>
     *   <li>followers: partitions for which the broker is now a follower or follower with isr or replica updates (partition epoch bump on follower)</li>
     *   <li>topicIds: a map of topic names to topic IDs in leaders and followers changes</li>
     *   <li>directoryIds: partitions for which directory id changes or newly added to the broker</li>
     *   <li>mirrorTopicStates: topics for which a mirror topic state change record was replayed, or the mirror name or desired mirror state changed</li>
     *   <li>writeStates: local replicas whose write fence or seal may have changed</li>
     * </ul>
     * <p>
     * Leader epoch bumps are a strict subset of all partition epoch bumps, so all partitions in electedLeaders will be in leaders.
     *
     * @param brokerId the broker id
     * @return the LocalReplicaChanges that cover changes in the broker
     */
    @SuppressWarnings({"checkstyle:cyclomaticComplexity", "checkstyle:NPathComplexity"})
    public LocalReplicaChanges localChanges(int brokerId) {
        Set<TopicPartition> deletes = new HashSet<>();
        Map<TopicPartition, LocalReplicaChanges.PartitionInfo> electedLeaders = new HashMap<>();
        Map<TopicPartition, LocalReplicaChanges.PartitionInfo> leaders = new HashMap<>();
        Map<TopicPartition, LocalReplicaChanges.PartitionInfo> followers = new HashMap<>();
        Map<String, Uuid> topicIds = new HashMap<>();
        Map<TopicIdPartition, Uuid> directoryIds = new HashMap<>();
        Map<Uuid, TopicImage.Mirror> mirrorTopicChanges = new HashMap<>();

        // Compare against the topic image in the parent TopicsImage rather than this delta's own image.
        // When a broker loads a snapshot after being offline, its local metadata log may contain a stale
        // mirror association that was removed while it was offline. Comparing against the parent image
        // ensures that this removal is detected.
        // Example: local log (mirror-A, MIRRORING) --> fetched snapshot or incremental update (null, UNKNOWN).
        mirrorTopicStateChange().ifPresent(mirror -> mirrorTopicChanges.put(id(), mirror));

        Set<Integer> discardedPartitions = new HashSet<>(removedPartitions);
        // A recreated ID continues after data that has been deleted: delete the replica that holds the removed
        // data, then treat the new registration below as a partition this broker has never seen.
        discardedPartitions.addAll(recreatedPartitions);
        for (int discardedId : discardedPartitions) {
            PartitionRegistration prevPartition = image.partitions().get(discardedId);
            if (prevPartition != null && Replicas.contains(prevPartition.replicas, brokerId)) {
                deletes.add(new TopicPartition(name(), discardedId));
            }
        }

        for (Entry<Integer, PartitionRegistration> entry : partitionChanges.entrySet()) {
            if (removedPartitions.contains(entry.getKey())) {
                continue;
            }
            if (!Replicas.contains(entry.getValue().replicas, brokerId)) {
                PartitionRegistration prevPartition = image.partitions().get(entry.getKey());
                if (prevPartition != null && Replicas.contains(prevPartition.replicas, brokerId)) {
                    deletes.add(new TopicPartition(name(), entry.getKey()));
                }
            } else if (entry.getValue().leader == brokerId) {
                PartitionRegistration prevPartition = previousRegistrationUnlessRecreated(entry.getKey());
                if (prevPartition == null || prevPartition.partitionEpoch != entry.getValue().partitionEpoch) {
                    TopicPartition tp = new TopicPartition(name(), entry.getKey());
                    LocalReplicaChanges.PartitionInfo partitionInfo = new LocalReplicaChanges.PartitionInfo(id(), entry.getValue());
                    leaders.put(tp, partitionInfo);
                    if (prevPartition == null || prevPartition.leaderEpoch != entry.getValue().leaderEpoch) {
                        electedLeaders.put(tp, partitionInfo);
                    }
                    topicIds.putIfAbsent(name(), id());
                }
            } else {
                PartitionRegistration prevPartition = previousRegistrationUnlessRecreated(entry.getKey());
                if (prevPartition == null || prevPartition.partitionEpoch != entry.getValue().partitionEpoch) {
                    followers.put(
                        new TopicPartition(name(), entry.getKey()),
                        new LocalReplicaChanges.PartitionInfo(id(), entry.getValue())
                    );
                    topicIds.putIfAbsent(name(), id());
                }
            }

            try {
                PartitionRegistration prevPartition = previousRegistrationUnlessRecreated(entry.getKey());
                if (prevPartition == null || prevPartition.directory(brokerId) != entry.getValue().directory(brokerId)) {
                    directoryIds.put(
                        new TopicIdPartition(id(), new TopicPartition(name(), entry.getKey())),
                        entry.getValue().directory(brokerId)
                    );
                }
            } catch (IllegalArgumentException e) {
                // Do nothing if broker isn't part of the replica set.
            }
        }

        // The write fence and the seal of a local replica follow the drain state. They can only have changed
        // for a partition whose drain record this delta replayed or cancelled. A replica that this delta
        // registers or changes is included when its partition is draining, so that a replica which is new to
        // this broker starts with the fence that its partition already has. A snapshot may have skipped a
        // cancellation, so every partition that it describes is reconciled.
        Map<TopicPartition, LocalReplicaChanges.WriteState> writeStates = new HashMap<>();
        Set<Integer> candidates = new HashSet<>(drainChanges.keySet());
        candidates.addAll(resumedPartitions);
        for (int partitionId : partitionChanges.keySet()) {
            if (fromSnapshot || drainAfter(partitionId) != null) {
                candidates.add(partitionId);
            }
        }
        for (int partitionId : candidates) {
            if (removedPartitions.contains(partitionId)) {
                continue;
            }
            PartitionRegistration partition = partitionChanges.getOrDefault(partitionId, image.partitions().get(partitionId));
            if (partition != null && Replicas.contains(partition.replicas, brokerId)) {
                writeStates.put(new TopicPartition(name(), partitionId),
                    LocalReplicaChanges.WriteState.of(drainAfter(partitionId)));
            }
        }

        return new LocalReplicaChanges(deletes, electedLeaders, leaders, followers, topicIds, directoryIds,
            mirrorTopicChanges, writeStates);
    }

    /**
     * The registration in the previous image that the changed partition continues, or null when the partition
     * is new or its ID was removed and created again.
     */
    private PartitionRegistration previousRegistrationUnlessRecreated(int partitionId) {
        return recreatedPartitions.contains(partitionId) ? null : image.partitions().get(partitionId);
    }

    @Override
    public String toString() {
        return "TopicDelta(" +
                "partitionChanges=" + partitionChanges +
                (mirrorRecordReplayed ? ", mirror=" + mirror : "") +
                ')';
    }
}
