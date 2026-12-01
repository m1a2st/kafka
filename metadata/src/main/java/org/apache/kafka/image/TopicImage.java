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
import org.apache.kafka.common.metadata.PartitionDrainingRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.image.node.TopicImageNode;
import org.apache.kafka.image.writer.ImageWriter;
import org.apache.kafka.image.writer.ImageWriterOptions;
import org.apache.kafka.metadata.PartitionRegistration;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;


/**
 * Represents a topic in the metadata image.
 *
 * This class is thread-safe.
 */
public record TopicImage(String name, Uuid id, Map<Integer, PartitionRegistration> partitions,
                         Map<Integer, Long> drainingPartitionDeadlines, int partitionIdHighWatermark,
                         Set<Integer> forcedDrainingPartitions, int recreationLeaderEpoch,
                         Map<Integer, Integer> drainConfirmedPartitionEpochs) {
    public TopicImage(String name, Uuid id, Map<Integer, PartitionRegistration> partitions) {
        this(name, id, partitions, Map.of(), 0, Set.of());
    }

    public TopicImage(String name, Uuid id, Map<Integer, PartitionRegistration> partitions,
                      Map<Integer, Long> drainingPartitionDeadlines, int partitionIdHighWatermark,
                      Set<Integer> forcedDrainingPartitions) {
        this(name, id, partitions, drainingPartitionDeadlines, partitionIdHighWatermark, forcedDrainingPartitions, 0);
    }

    public TopicImage(String name, Uuid id, Map<Integer, PartitionRegistration> partitions,
                      Map<Integer, Long> drainingPartitionDeadlines, int partitionIdHighWatermark,
                      Set<Integer> forcedDrainingPartitions, int recreationLeaderEpoch) {
        this(name, id, partitions, drainingPartitionDeadlines, partitionIdHighWatermark, forcedDrainingPartitions,
            recreationLeaderEpoch, Map.of());
    }

    public TopicImage(String name, Uuid id, Map<Integer, PartitionRegistration> partitions,
                      Map<Integer, Long> drainingPartitionDeadlines) {
        this(name, id, partitions, drainingPartitionDeadlines, 0, Set.of());
    }

    public TopicImage(String name, Uuid id, Map<Integer, PartitionRegistration> partitions,
                      Map<Integer, Long> drainingPartitionDeadlines, int partitionIdHighWatermark) {
        this(name, id, partitions, drainingPartitionDeadlines, partitionIdHighWatermark, Set.of());
    }

    public TopicImage {
        partitionIdHighWatermark = Math.max(partitionIdHighWatermark,
            partitions.keySet().stream().mapToInt(idValue -> idValue + 1).max().orElse(0));
        partitions = Collections.unmodifiableMap(partitions);
        drainingPartitionDeadlines = Map.copyOf(drainingPartitionDeadlines);
        Set<Integer> forced = new HashSet<>(forcedDrainingPartitions);
        forced.retainAll(drainingPartitionDeadlines.keySet());
        forcedDrainingPartitions = Set.copyOf(forced);
        Map<Integer, Integer> confirmed = new HashMap<>(drainConfirmedPartitionEpochs);
        confirmed.keySet().retainAll(drainingPartitionDeadlines.keySet());
        drainConfirmedPartitionEpochs = Map.copyOf(confirmed);
    }

    /**
     * True if the current leader has confirmed, at the partition's current epoch, that the draining partition
     * is safe to remove. A confirmation made at an earlier partition epoch no longer applies.
     */
    public boolean isDrainConfirmed(int partitionId) {
        PartitionRegistration partition = partitions.get(partitionId);
        Integer confirmedPartitionEpoch = drainConfirmedPartitionEpochs.get(partitionId);
        return partition != null && confirmedPartitionEpoch != null &&
            confirmedPartitionEpoch == partition.partitionEpoch;
    }

    public Set<Integer> drainingPartitions() {
        return drainingPartitionDeadlines.keySet();
    }

    public void write(ImageWriter writer, ImageWriterOptions options) {
        TopicRecord topicRecord = new TopicRecord().setName(name).setTopicId(id);
        int currentHighWatermark = partitions.keySet().stream().mapToInt(partitionId -> partitionId + 1).max().orElse(0);
        if (partitionIdHighWatermark > currentHighWatermark) {
            topicRecord.setPartitionIdHighWatermark(partitionIdHighWatermark);
        }
        if (recreationLeaderEpoch > 0) {
            // Removed partitions leave no record behind; keep the epoch floor for their next incarnation.
            topicRecord.setRecreationLeaderEpoch(recreationLeaderEpoch);
        }
        writer.write(0, topicRecord);
        for (Entry<Integer, PartitionRegistration> entry : partitions.entrySet()) {
            int partitionId = entry.getKey();
            PartitionRegistration partition = entry.getValue();
            writer.write(partition.toRecord(id, partitionId, options));
        }
        for (Entry<Integer, Long> entry : drainingPartitionDeadlines.entrySet()) {
            writer.write(0, new PartitionDrainingRecord().
                setTopicId(id).
                setPartitionId(entry.getKey()).
                setDeadlineMs(entry.getValue()).
                setForce(forcedDrainingPartitions.contains(entry.getKey())).
                setConfirmedPartitionEpoch(drainConfirmedPartitionEpochs.getOrDefault(entry.getKey(), -1)));
        }
    }

    @Override
    public String toString() {
        return new TopicImageNode(this).stringify();
    }
}
