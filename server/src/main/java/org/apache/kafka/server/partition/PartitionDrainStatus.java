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

package org.apache.kafka.server.partition;

import org.apache.kafka.common.Uuid;

/**
 * What the leader of a draining partition reports to the controller: that a partition whose writes are fenced is
 * safe to remove, or the final offset of a partition that is sealed.
 *
 * @param topicId           The topic ID.
 * @param partitionId       The partition ID.
 * @param leaderEpoch       The leader epoch at which the partition was evaluated.
 * @param partitionEpoch    The partition epoch at which the partition was evaluated.
 * @param metadataOffset    The metadata offset that the broker had applied when it evaluated the partition.
 * @param logEndOffset      The log end offset of a sealed partition, or -1 for a partition that is not sealed.
 * @param blockedReason     Why there is nothing to report yet, or an empty string if there is.
 */
public record PartitionDrainStatus(Uuid topicId, int partitionId, int leaderEpoch, int partitionEpoch,
                                   long metadataOffset, long logEndOffset, String blockedReason) {
    public static final long NO_LOG_END_OFFSET = -1L;

    public boolean ready() {
        return blockedReason.isEmpty();
    }

    /**
     * True if this is the final offset of a sealed partition, false if it confirms that an unsealed partition is
     * safe to remove.
     */
    public boolean isFinalOffset() {
        return logEndOffset != NO_LOG_END_OFFSET;
    }
}
