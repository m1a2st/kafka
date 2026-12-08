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

/**
 * The step that a partition has reached while it is drained before removal, as reported by
 * {@link org.apache.kafka.clients.admin.Admin#describeTopics(java.util.Collection)}.
 */
@InterfaceAudience.Public
public enum PartitionDrainState {
    /**
     * The partition is active.
     */
    NOT_DRAINING,
    /**
     * The partition is draining and data writes are still accepted.
     */
    WRITE_GRACE,
    /**
     * Data writes are rejected. The leader has not confirmed transaction safety at the current partition epoch.
     */
    WRITES_FENCED,
    /**
     * Data writes are rejected and the leader has confirmed transaction safety.
     */
    CONFIRMED,
    /**
     * Nothing more is appended to the partition. The leader has not reported the final offset.
     */
    SEALED,
    /**
     * The partition is sealed and its final offset is recorded. It is removed as soon as every higher partition
     * ID of its topic has been removed.
     */
    READY_FOR_REMOVAL,
    /**
     * The partition is draining, but its step is not available: the description came from the Metadata API, or
     * the broker reported a value that this client does not know.
     */
    UNKNOWN;

    /**
     * Convert the value of the DrainState field of a DescribeTopicPartitions response.
     */
    public static PartitionDrainState fromId(byte id) {
        switch (id) {
            case 0: return NOT_DRAINING;
            case 1: return WRITE_GRACE;
            case 2: return WRITES_FENCED;
            case 3: return CONFIRMED;
            case 4: return SEALED;
            case 5: return READY_FOR_REMOVAL;
            default: return UNKNOWN;
        }
    }
}
