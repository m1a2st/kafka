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

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.InvalidMirrorException;
import org.apache.kafka.common.metadata.MirrorTopicStateChangeRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.image.node.TopicImageNode;
import org.apache.kafka.image.writer.ImageWriter;
import org.apache.kafka.image.writer.ImageWriterOptions;
import org.apache.kafka.metadata.PartitionDrain;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.RemovedPartition;
import org.apache.kafka.server.mirror.MirrorPartition;
import org.apache.kafka.server.mirror.MirrorPartitionState;

import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;


/**
 * Represents a topic in the metadata image.
 *
 * This class is thread-safe.
 *
 * @param name              The topic name.
 * @param id                The topic ID.
 * @param mirror            The mirror state. Must not be null; use {@link UnboundMirror} if the topic is not
 *                          associated with a mirror.
 * @param partitions        The retained partitions of the topic, active and draining.
 * @param drains            The drain state of each draining partition.
 * @param removedPartitions Where each partition ID ended that was removed from the topic and has not been
 *                          created again.
 */
public record TopicImage(String name, Uuid id, Mirror mirror, Map<Integer, PartitionRegistration> partitions,
                         Map<Integer, PartitionDrain> drains,
                         Map<Integer, RemovedPartition> removedPartitions) {

    public sealed interface Mirror permits BoundMirror, UnboundMirror {

    }

    /**
     * The mirror state of a mirrored topic.
     *
     * @param name         The name of the mirror. Never null.
     * @param desiredState The desired mirror partition state.
     */
    public record BoundMirror(String name, MirrorPartitionState desiredState) implements Mirror {
        private static final EnumSet<MirrorPartitionState> ALLOWED_DESIRED_STATES = EnumSet.of(
                MirrorPartitionState.MIRRORING,
                MirrorPartitionState.PAUSED,
                MirrorPartitionState.STOPPED);

        public BoundMirror {
            Objects.requireNonNull(name, "mirror name must not be null");
            Objects.requireNonNull(desiredState, "desiredState must not be null");
            try {
                MirrorPartition.validateMirrorName(name);
            } catch (InvalidMirrorException e) {
                throw new IllegalArgumentException("invalid bound mirror: name=" + name + ", desiredState=" + desiredState, e);
            }
            if (!ALLOWED_DESIRED_STATES.contains(desiredState)) {
                throw new IllegalArgumentException("invalid bound mirror: name=" + name + ", desiredState=" + desiredState);
            }
        }
    }

    /**
     * The mirror state when no mirror is associated with the topic.
     */
    public record UnboundMirror() implements Mirror {
    }

    /**
     * Creates an image of a topic which is not associated with a mirror.
     */
    public TopicImage(String name, Uuid id, Map<Integer, PartitionRegistration> partitions) {
        this(name, id, new UnboundMirror(), partitions);
    }

    /**
     * Creates an image of a topic that has no draining and no removed partitions.
     */
    public TopicImage(String name, Uuid id, Mirror mirror, Map<Integer, PartitionRegistration> partitions) {
        this(name, id, mirror, partitions, Map.of(), Map.of());
    }

    /**
     * Creates an image of a topic which is not associated with a mirror and has no removed partitions.
     */
    public TopicImage(String name, Uuid id, Map<Integer, PartitionRegistration> partitions,
                      Map<Integer, PartitionDrain> drains) {
        this(name, id, partitions, drains, Map.of());
    }

    /**
     * Creates an image of a topic which is not associated with a mirror.
     */
    public TopicImage(String name, Uuid id, Map<Integer, PartitionRegistration> partitions,
                      Map<Integer, PartitionDrain> drains,
                      Map<Integer, RemovedPartition> removedPartitions) {
        this(name, id, new UnboundMirror(), partitions, drains, removedPartitions);
    }

    public TopicImage {
        Objects.requireNonNull(mirror);
        partitions = Collections.unmodifiableMap(partitions);
        // Only a retained partition can be draining, and only an absent ID can be listed as removed.
        Map<Integer, PartitionDrain> retainedDrains = new HashMap<>(drains);
        retainedDrains.keySet().retainAll(partitions.keySet());
        drains = Map.copyOf(retainedDrains);
        Map<Integer, RemovedPartition> absentRemoved = new HashMap<>(removedPartitions);
        absentRemoved.keySet().removeAll(partitions.keySet());
        removedPartitions = Map.copyOf(absentRemoved);
    }

    public Set<Integer> drainingPartitions() {
        return drains.keySet();
    }

    /**
     * The number of partitions that producers write to: the retained partitions that are not draining.
     */
    public int activePartitionCount() {
        return partitions.size() - drains.size();
    }

    /**
     * True if the current leader has confirmed, at the partition's current epoch, that the draining partition
     * is safe to remove. A confirmation made at an earlier partition epoch no longer applies.
     */
    public boolean isDrainConfirmed(int partitionId) {
        PartitionRegistration partition = partitions.get(partitionId);
        PartitionDrain drain = drains.get(partitionId);
        return partition != null && drain != null && drain.isConfirmedAt(partition.partitionEpoch);
    }

    /**
     * The step of the drain that a partition has reached.
     */
    public PartitionDrain.State drainState(int partitionId) {
        PartitionRegistration partition = partitions.get(partitionId);
        PartitionDrain drain = drains.get(partitionId);
        if (partition == null || drain == null) {
            return PartitionDrain.State.NOT_DRAINING;
        }
        return drain.state(partition.partitionEpoch);
    }

    /**
     * True if the partition ID was removed from this topic and has not been created again.
     */
    public boolean isPartitionRemoved(int partitionId) {
        return removedPartitions.containsKey(partitionId);
    }

    public void write(ImageWriter writer, ImageWriterOptions options) {
        TopicRecord topicRecord = new TopicRecord().setName(name).setTopicId(id);
        short topicRecordVersion = options.metadataVersion() == null ? 0 : options.metadataVersion().topicRecordVersion();
        if (!removedPartitions.isEmpty()) {
            if (topicRecordVersion >= 1) {
                // The removed partitions leave no record behind. Keep where they ended, so that an ID that is
                // created again continues after the removed data.
                new TreeMap<>(removedPartitions).forEach((partitionId, removed) ->
                    topicRecord.removedPartitions().add(new TopicRecord.RemovedPartition().
                        setPartitionId(partitionId).
                        setFinalOffset(removed.finalOffset()).
                        setFinalLeaderEpoch(removed.finalLeaderEpoch())));
            } else {
                options.handleLoss("the removed partitions of one or more topics");
            }
        }
        writer.write(topicRecordVersion, topicRecord);
        if (mirror instanceof BoundMirror boundMirror) {
            if (!options.metadataVersion().isClusterMirroringSupported()) {
                options.handleLoss("cluster mirror topic state change");
            } else {
                writer.write(0, new MirrorTopicStateChangeRecord().
                        setTopicName(name).
                        setMirrorName(boundMirror.name()).
                        setDesiredState(boundMirror.desiredState().value()));
            }
        }
        for (Entry<Integer, PartitionRegistration> entry : partitions.entrySet()) {
            int partitionId = entry.getKey();
            PartitionRegistration partition = entry.getValue();
            writer.write(partition.toRecord(id, partitionId, options));
        }
        if (!drains.isEmpty()) {
            if (options.metadataVersion() != null && options.metadataVersion().isDeletePartitionsSupported()) {
                new TreeMap<>(drains).forEach((partitionId, drain) ->
                    writer.write(0, drain.toRecord(id, partitionId)));
            } else {
                options.handleLoss("the drain state of one or more partitions");
            }
        }
    }

    @Override
    public String toString() {
        return new TopicImageNode(this).stringify();
    }
}
