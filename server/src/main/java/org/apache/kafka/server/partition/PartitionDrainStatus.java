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
 * The leader's view of whether a draining partition is safe to remove.
 *
 * @param topicId           The topic ID.
 * @param partitionId       The partition ID.
 * @param leaderEpoch       The leader epoch at which the partition was evaluated.
 * @param partitionEpoch    The partition epoch at which the partition was evaluated.
 * @param metadataOffset    The metadata offset that the broker had applied when it evaluated the partition.
 * @param blockedReason     Why removal is not yet safe, or an empty string if it is.
 */
public record PartitionDrainStatus(Uuid topicId, int partitionId, int leaderEpoch, int partitionEpoch,
                                   long metadataOffset, String blockedReason) {
    public boolean ready() {
        return blockedReason.isEmpty();
    }
}
