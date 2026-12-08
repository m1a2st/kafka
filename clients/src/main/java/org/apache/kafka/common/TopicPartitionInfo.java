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

package org.apache.kafka.common;

import org.apache.kafka.common.annotation.InterfaceAudience;

import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.stream.Collectors;

/**
 * A class containing leadership, replicas and ISR information for a topic partition.
 */
@InterfaceAudience.Public
public class TopicPartitionInfo {
    private final int partition;
    private final Node leader;
    private final List<Node> replicas;
    private final List<Node> isr;
    private final List<Node> elr;
    private final List<Node> lastKnownElr;
    private final PartitionDrainState drainState;
    private final long drainWriteFenceMs;
    private final long drainDeadlineMs;

    /**
     * Create an instance of this class with the provided parameters.
     *
     * @param partition the partition id
     * @param leader the leader of the partition or null if there is none.
     * @param replicas the replicas of the partition in the same order as the replica assignment (the preferred replica
     *                 is the head of the list)
     * @param isr the in-sync replicas
     * @param elr the eligible leader replicas
     * @param lastKnownElr the last known eligible leader replicas.
     */
    public TopicPartitionInfo(
        int partition,
        Node leader,
        List<Node> replicas,
        List<Node> isr,
        List<Node> elr,
        List<Node> lastKnownElr
    ) {
        this(partition, leader, replicas, isr, elr, lastKnownElr, PartitionDrainState.NOT_DRAINING, -1L, -1L);
    }

    /**
     * Create an instance including the state of the drain that precedes the removal of a partition.
     *
     * @param partition the partition id
     * @param leader the leader of the partition or null if there is none
     * @param replicas the replicas in replica assignment order
     * @param isr the in-sync replicas
     * @param elr the eligible leader replicas, or null if unavailable
     * @param lastKnownElr the last known eligible leader replicas, or null if unavailable
     * @param drainState the step that the drain of the partition has reached
     * @param drainWriteFenceMs the time in milliseconds since the epoch from which the partition rejects data
     *                          writes, or a negative value if unavailable
     * @param drainDeadlineMs the earliest removal time in milliseconds since the epoch, or a negative value if
     *                        unavailable
     */
    public TopicPartitionInfo(
        int partition,
        Node leader,
        List<Node> replicas,
        List<Node> isr,
        List<Node> elr,
        List<Node> lastKnownElr,
        PartitionDrainState drainState,
        long drainWriteFenceMs,
        long drainDeadlineMs
    ) {
        this.partition = partition;
        this.leader = leader;
        this.replicas = Collections.unmodifiableList(replicas);
        this.isr = Collections.unmodifiableList(isr);
        this.elr = elr == null ? null : Collections.unmodifiableList(elr);
        this.lastKnownElr = lastKnownElr == null ? null : Collections.unmodifiableList(lastKnownElr);
        this.drainState = Objects.requireNonNull(drainState, "drainState");
        this.drainWriteFenceMs = drainWriteFenceMs < 0 ? -1L : drainWriteFenceMs;
        this.drainDeadlineMs = drainDeadlineMs < 0 ? -1L : drainDeadlineMs;
    }

    public TopicPartitionInfo(int partition, Node leader, List<Node> replicas, List<Node> isr) {
        this(partition, leader, replicas, isr, null, null, PartitionDrainState.NOT_DRAINING, -1L, -1L);
    }

    /**
     * Return the partition id.
     */
    public int partition() {
        return partition;
    }

    /**
     * Return the leader of the partition or null if there is none.
     */
    public Node leader() {
        return leader;
    }

    /**
     * Return the replicas of the partition in the same order as the replica assignment. The preferred replica is the
     * head of the list.
     *
     * Brokers with version lower than 0.11.0.0 return the replicas in unspecified order due to a bug.
     */
    public List<Node> replicas() {
        return replicas;
    }

    /**
     * Return the in-sync replicas of the partition. Note that the ordering of the result is unspecified.
     */
    public List<Node> isr() {
        return isr;
    }

    /**
     * Return the eligible leader replicas of the partition. Note that the ordering of the result is unspecified.
     */
    public List<Node> elr() {
        return elr;
    }

    /**
     * Return the last known eligible leader replicas of the partition. Note that the ordering of the result is unspecified.
     */
    public List<Node> lastKnownElr() {
        return lastKnownElr;
    }

    /**
     * Return whether the partition is draining before removal. A broker that does not support
     * draining information reports false.
     */
    public boolean isDraining() {
        return drainState != PartitionDrainState.NOT_DRAINING;
    }

    /**
     * Return the step that the drain of the partition has reached. This is
     * {@link PartitionDrainState#NOT_DRAINING} for an active partition, and {@link PartitionDrainState#UNKNOWN}
     * for a draining partition that was described through the Metadata API, including descriptions by topic ID.
     */
    public PartitionDrainState drainState() {
        return drainState;
    }

    /**
     * Return the time in milliseconds since the epoch from which the partition rejects data writes, if
     * available. Before the controller has recorded the write fence, this is the planned time.
     */
    public OptionalLong drainWriteFenceMs() {
        return drainWriteFenceMs < 0 ? OptionalLong.empty() : OptionalLong.of(drainWriteFenceMs);
    }

    /**
     * Return the earliest removal time in milliseconds since the epoch, if available.
     * Removal may wait longer for transaction safety. The deadline is unavailable
     * when describing topics through the Metadata API, including descriptions by topic ID.
     */
    public OptionalLong drainDeadlineMs() {
        return drainDeadlineMs < 0 ? OptionalLong.empty() : OptionalLong.of(drainDeadlineMs);
    }

    @Override
    public String toString() {
        String elrString = elr != null ? elr.stream().map(Node::toString).collect(Collectors.joining(", ")) : "N/A";
        String lastKnownElrString = lastKnownElr != null ? lastKnownElr.stream().map(Node::toString).collect(Collectors.joining(", ")) : "N/A";
        return "(partition=" + partition + ", leader=" + leader + ", replicas=" +
            replicas.stream().map(Node::toString).collect(Collectors.joining(", ")) + ", isr=" + isr.stream().map(Node::toString).collect(Collectors.joining(", ")) +
            ", elr=" + elrString + ", lastKnownElr=" + lastKnownElrString +
            (isDraining() ? ", drainState=" + drainState + ", drainWriteFenceMs=" + drainWriteFenceMs +
                ", drainDeadlineMs=" + drainDeadlineMs : "") + ")";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;

        TopicPartitionInfo that = (TopicPartitionInfo) o;

        return partition == that.partition &&
            drainState == that.drainState &&
            drainWriteFenceMs == that.drainWriteFenceMs &&
            drainDeadlineMs == that.drainDeadlineMs &&
            Objects.equals(leader, that.leader) &&
            Objects.equals(replicas, that.replicas) &&
            Objects.equals(isr, that.isr) &&
            Objects.equals(elr, that.elr) &&
            Objects.equals(lastKnownElr, that.lastKnownElr);
    }

    @Override
    public int hashCode() {
        int result = partition;
        result = 31 * result + (leader != null ? leader.hashCode() : 0);
        result = 31 * result + (replicas != null ? replicas.hashCode() : 0);
        result = 31 * result + (isr != null ? isr.hashCode() : 0);
        result = 31 * result + (elr != null ? elr.hashCode() : 0);
        result = 31 * result + (lastKnownElr != null ? lastKnownElr.hashCode() : 0);
        result = 31 * result + drainState.hashCode();
        result = 31 * result + Long.hashCode(drainWriteFenceMs);
        result = 31 * result + Long.hashCode(drainDeadlineMs);
        return result;
    }
}
