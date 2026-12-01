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
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.Replicas;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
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
    private final Set<Integer> resumedPartitions = new HashSet<>();
    private final Set<Integer> recreatedPartitions = new HashSet<>();
    private int partitionIdHighWatermark;
    private int recreationLeaderEpoch;
    private final Map<Integer, Long> drainingPartitionDeadlines = new HashMap<>();
    private final Set<Integer> forcedDrainingPartitions = new HashSet<>();
    private final Map<Integer, Integer> drainConfirmedPartitionEpochs = new HashMap<>();
    private final Map<Integer, Integer> partitionToUncleanLeaderElectionCount = new HashMap<>();
    private final Map<Integer, Integer> partitionToElrElectionCount = new HashMap<>();

    public TopicDelta(TopicImage image) {
        this.image = image;
        this.partitionIdHighWatermark = image.partitionIdHighWatermark();
        this.recreationLeaderEpoch = image.recreationLeaderEpoch();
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
     * Partition IDs that are present in both the previous and the new image but as different
     * incarnations: the ID was removed and created again, either explicitly within this delta or
     * between the previous image and a loaded snapshot. State kept for the previous incarnation,
     * such as the local replica, must be discarded rather than carried over.
     */
    public Set<Integer> recreatedPartitions() {
        return recreatedPartitions;
    }

    /**
     * Returns the registration immediately before an explicit removal, including the removal of
     * the previous incarnation of a recreated ID, or null for a snapshot omission.
     */
    public PartitionRegistration partitionBeforeRemoval(int partitionId) {
        return removedPartitionRegistrations.get(partitionId);
    }

    public void replayRemovePartition(int partitionId) {
        PartitionRegistration previous = partitionChanges.getOrDefault(partitionId, image.partitions().get(partitionId));
        if (previous != null) {
            removedPartitionRegistrations.put(partitionId, previous);
            // Every later incarnation of an ID in this topic starts above the epochs of this one.
            recreationLeaderEpoch = Math.max(recreationLeaderEpoch, previous.leaderEpoch + 1);
        }
        removePartition(partitionId);
    }

    private void removePartition(int partitionId) {
        partitionChanges.remove(partitionId);
        removedPartitions.add(partitionId);
        drainingPartitionDeadlines.remove(partitionId);
        forcedDrainingPartitions.remove(partitionId);
        drainConfirmedPartitionEpochs.remove(partitionId);
        resumedPartitions.remove(partitionId);
        recreatedPartitions.remove(partitionId);
    }

    void finishSnapshot(TopicImage previousImage) {
        previousImage.partitions().forEach((partitionId, previous) -> {
            PartitionRegistration current = partitionChanges.get(partitionId);
            if (current == null) {
                // A snapshot cannot tell us who led this partition immediately before its removal.
                removePartition(partitionId);
            } else if (current.startLeaderEpoch != previous.startLeaderEpoch) {
                // The snapshot skipped over the removal and recreation of this ID.
                recreatedPartitions.add(partitionId);
            }
        });
    }

    public void replayPartitionDraining(int partitionId, long deadlineMs) {
        replayPartitionDraining(partitionId, deadlineMs, false);
    }

    public void replayPartitionDraining(int partitionId, long deadlineMs, boolean force) {
        replayPartitionDraining(partitionId, deadlineMs, force, -1);
    }

    public void replayPartitionDraining(int partitionId, long deadlineMs, boolean force, int confirmedPartitionEpoch) {
        // Each record replaces the whole drain state of the partition, including a previous confirmation.
        if (deadlineMs < 0) {
            drainingPartitionDeadlines.remove(partitionId);
            forcedDrainingPartitions.remove(partitionId);
            drainConfirmedPartitionEpochs.remove(partitionId);
            resumedPartitions.add(partitionId);
        } else {
            drainingPartitionDeadlines.put(partitionId, deadlineMs);
            if (force) {
                forcedDrainingPartitions.add(partitionId);
            } else {
                forcedDrainingPartitions.remove(partitionId);
            }
            if (confirmedPartitionEpoch >= 0) {
                drainConfirmedPartitionEpochs.put(partitionId, confirmedPartitionEpoch);
            } else {
                drainConfirmedPartitionEpochs.remove(partitionId);
            }
            resumedPartitions.remove(partitionId);
        }
    }

    public Set<Integer> drainingPartitions() {
        return drainingPartitionDeadlines.keySet();
    }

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
        partitionIdHighWatermark = Math.max(partitionIdHighWatermark, partitionId + 1);
        PartitionRegistration imagePartition = image.partitions().get(partitionId);
        if (removedPartitions.remove(partitionId)) {
            // The ID was removed earlier in this delta and is now created again as a new incarnation.
            // Keep the removed registration so that replicas of the old incarnation can be cleaned up.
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
        Map<Integer, Long> newDraining = new HashMap<>(image.drainingPartitionDeadlines());
        newDraining.putAll(drainingPartitionDeadlines);
        newDraining.keySet().removeAll(resumedPartitions);
        newDraining.keySet().removeAll(removedPartitions);
        Set<Integer> newForcedDraining = new HashSet<>(image.forcedDrainingPartitions());
        // A new drain record replaces the previous override, including when force is false.
        newForcedDraining.removeAll(drainingPartitionDeadlines.keySet());
        newForcedDraining.addAll(forcedDrainingPartitions);
        newForcedDraining.retainAll(newDraining.keySet());
        Map<Integer, Integer> newDrainConfirmed = new HashMap<>(image.drainConfirmedPartitionEpochs());
        newDrainConfirmed.keySet().removeAll(drainingPartitionDeadlines.keySet());
        newDrainConfirmed.putAll(drainConfirmedPartitionEpochs);
        newDrainConfirmed.keySet().retainAll(newDraining.keySet());
        return new TopicImage(image.name(), image.id(), newPartitions, newDraining, partitionIdHighWatermark,
            newForcedDraining, recreationLeaderEpoch, newDrainConfirmed);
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

        Set<Integer> discardedPartitions = new HashSet<>(removedPartitions);
        // A recreated ID is a new incarnation: delete the replica hosted for the previous one, then
        // treat the new registration below as a partition this broker has never seen.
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
                PartitionRegistration prevPartition = previousIncarnationAwarePartition(entry.getKey());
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
                PartitionRegistration prevPartition = previousIncarnationAwarePartition(entry.getKey());
                if (prevPartition == null || prevPartition.partitionEpoch != entry.getValue().partitionEpoch) {
                    followers.put(
                        new TopicPartition(name(), entry.getKey()),
                        new LocalReplicaChanges.PartitionInfo(id(), entry.getValue())
                    );
                    topicIds.putIfAbsent(name(), id());
                }
            }

            try {
                PartitionRegistration prevPartition = previousIncarnationAwarePartition(entry.getKey());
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

        Set<TopicPartition> draining = new HashSet<>();
        Set<TopicPartition> resumed = new HashSet<>();
        Set<Integer> changedState = new HashSet<>(partitionChanges.keySet());
        changedState.addAll(drainingPartitionDeadlines.keySet());
        changedState.addAll(resumedPartitions);
        for (int partitionId : changedState) {
            if (removedPartitions.contains(partitionId)) {
                continue;
            }
            PartitionRegistration partition = partitionChanges.getOrDefault(partitionId, image.partitions().get(partitionId));
            if (partition != null && Replicas.contains(partition.replicas, brokerId)) {
                TopicPartition topicPartition = new TopicPartition(name(), partitionId);
                if (!resumedPartitions.contains(partitionId) &&
                        (drainingPartitionDeadlines.containsKey(partitionId) || image.drainingPartitions().contains(partitionId))) {
                    draining.add(topicPartition);
                } else {
                    // Full snapshots omit canceled drains; reconcile active state for every touched replica.
                    resumed.add(topicPartition);
                }
            }
        }

        return new LocalReplicaChanges(deletes, electedLeaders, leaders, followers, topicIds, directoryIds, draining, resumed);
    }

    /**
     * The registration in the previous image that the changed partition continues, or null when
     * the partition is new or a new incarnation of a recreated ID.
     */
    private PartitionRegistration previousIncarnationAwarePartition(int partitionId) {
        return recreatedPartitions.contains(partitionId) ? null : image.partitions().get(partitionId);
    }

    @Override
    public String toString() {
        return "TopicDelta(" +
            "partitionChanges=" + partitionChanges +
            ')';
    }
}
