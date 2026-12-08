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

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.metadata.PartitionDrainingRecord;

/**
 * The drain state of one partition, as recorded by the latest {@link PartitionDrainingRecord} for it.
 *
 * A drain passes through these steps, each of which the controller records:
 * <ol>
 *   <li>write grace period: {@code writesFenced} is false and data writes are accepted;</li>
 *   <li>writes fenced: data writes are rejected and transaction markers are accepted;</li>
 *   <li>sealed: nothing more is appended;</li>
 *   <li>final offset recorded: the partition is removed once every higher ID of its topic is removed.</li>
 * </ol>
 *
 * @param deadlineMs              The earliest removal time in epoch milliseconds.
 * @param writeFenceMs            The time from which writes are fenced: the planned time while
 *                                {@code writesFenced} is false, the time the fence was recorded afterwards.
 * @param writesFenced            Whether brokers reject data writes.
 * @param confirmedPartitionEpoch The partition epoch at which the leader confirmed that removal is safe, or -1.
 * @param sealed                  Whether brokers append nothing more.
 * @param finalOffset             The log end offset reported by the leader of the sealed partition, or -1.
 */
public record PartitionDrain(
    long deadlineMs,
    long writeFenceMs,
    boolean writesFenced,
    int confirmedPartitionEpoch,
    boolean sealed,
    long finalOffset
) {
    public static final int NO_CONFIRMATION = -1;
    public static final long NO_FINAL_OFFSET = -1L;

    /**
     * The steps of a drain as reported by DescribeTopicPartitions. The ids are part of the protocol.
     */
    public enum State {
        NOT_DRAINING((byte) 0),
        WRITE_GRACE((byte) 1),
        WRITES_FENCED((byte) 2),
        CONFIRMED((byte) 3),
        SEALED((byte) 4),
        READY_FOR_REMOVAL((byte) 5);

        private final byte id;

        State(byte id) {
            this.id = id;
        }

        public byte id() {
            return id;
        }
    }

    public PartitionDrain {
        if (deadlineMs < 0) {
            throw new IllegalArgumentException("A drain needs a non-negative deadline, got " + deadlineMs);
        }
        if (writeFenceMs < 0) {
            throw new IllegalArgumentException("A drain needs a non-negative write fence time, got " + writeFenceMs);
        }
        if (sealed && !writesFenced) {
            throw new IllegalArgumentException("A sealed partition must have its writes fenced.");
        }
        if (finalOffset >= 0 && !sealed) {
            throw new IllegalArgumentException("Only a sealed partition has a final offset.");
        }
        if (confirmedPartitionEpoch < NO_CONFIRMATION || finalOffset < NO_FINAL_OFFSET) {
            throw new IllegalArgumentException("Invalid drain state: confirmedPartitionEpoch=" +
                confirmedPartitionEpoch + ", finalOffset=" + finalOffset);
        }
    }

    /**
     * Start a drain that is accepted at {@code nowMs}. The two intervals are consecutive, and both sums saturate,
     * so that a very large interval can never wrap into the negative cancellation sentinel.
     */
    public static PartitionDrain start(long nowMs, long writeGraceMs, long drainTimeoutMs) {
        long writeFenceMs = saturatedAdd(nowMs, writeGraceMs);
        long deadlineMs = saturatedAdd(writeFenceMs, drainTimeoutMs);
        return new PartitionDrain(deadlineMs, writeFenceMs, writeGraceMs == 0, NO_CONFIRMATION, false, NO_FINAL_OFFSET);
    }

    /**
     * @return whether the record describes a drain, as opposed to the cancellation of one.
     */
    public static boolean isDrain(PartitionDrainingRecord record) {
        return record.deadlineMs() >= 0;
    }

    public static PartitionDrain fromRecord(PartitionDrainingRecord record) {
        return new PartitionDrain(record.deadlineMs(), record.writeFenceMs(), record.writesFenced(),
            record.confirmedPartitionEpoch(), record.sealed(), record.finalOffset());
    }

    public PartitionDrainingRecord toRecord(Uuid topicId, int partitionId) {
        return new PartitionDrainingRecord().
            setTopicId(topicId).
            setPartitionId(partitionId).
            setDeadlineMs(deadlineMs).
            setWriteFenceMs(writeFenceMs).
            setWritesFenced(writesFenced).
            setConfirmedPartitionEpoch(confirmedPartitionEpoch).
            setSealed(sealed).
            setFinalOffset(finalOffset);
    }

    /**
     * The record that cancels the drain of a partition, which also lifts its write fence and its seal.
     */
    public static PartitionDrainingRecord cancellation(Uuid topicId, int partitionId) {
        return new PartitionDrainingRecord().
            setTopicId(topicId).
            setPartitionId(partitionId).
            setDeadlineMs(-1L).
            setWriteFenceMs(-1L);
    }

    /**
     * Fence the writes at {@code nowMs}. If the fence is recorded later than planned, the deadline moves later
     * by the same amount, so that the full drain interval follows the fence.
     */
    public PartitionDrain fenced(long nowMs) {
        if (writesFenced) {
            return this;
        }
        long delayMs = Math.max(0, nowMs - writeFenceMs);
        return new PartitionDrain(saturatedAdd(deadlineMs, delayMs), Math.max(nowMs, writeFenceMs), true,
            NO_CONFIRMATION, false, NO_FINAL_OFFSET);
    }

    public PartitionDrain confirmed(int partitionEpoch) {
        return new PartitionDrain(deadlineMs, writeFenceMs, writesFenced, partitionEpoch, sealed, finalOffset);
    }

    public PartitionDrain seal() {
        return new PartitionDrain(deadlineMs, writeFenceMs, writesFenced, confirmedPartitionEpoch, true, finalOffset);
    }

    public PartitionDrain withFinalOffset(long finalOffset) {
        return new PartitionDrain(deadlineMs, writeFenceMs, writesFenced, confirmedPartitionEpoch, sealed, finalOffset);
    }

    public boolean isConfirmedAt(int partitionEpoch) {
        return confirmedPartitionEpoch != NO_CONFIRMATION && confirmedPartitionEpoch == partitionEpoch;
    }

    public boolean hasFinalOffset() {
        return finalOffset != NO_FINAL_OFFSET;
    }

    /**
     * The step that the drain has reached for a partition at the given partition epoch.
     */
    public State state(int partitionEpoch) {
        if (sealed) {
            return hasFinalOffset() ? State.READY_FOR_REMOVAL : State.SEALED;
        } else if (!writesFenced) {
            return State.WRITE_GRACE;
        } else {
            return isConfirmedAt(partitionEpoch) ? State.CONFIRMED : State.WRITES_FENCED;
        }
    }

    private static long saturatedAdd(long a, long b) {
        return a > Long.MAX_VALUE - b ? Long.MAX_VALUE : a + b;
    }
}
