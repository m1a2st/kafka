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

package org.apache.kafka.clients.admin;

import org.apache.kafka.common.annotation.InterfaceAudience;

import java.util.Map;

/**
 * Describes the partitions to delete from a topic when calling
 * {@link Admin#deletePartitions(Map, DeletePartitionsOptions)}.
 */
@InterfaceAudience.Public
public class PartitionsToDelete {

    private final int totalCount;
    private boolean allowCompacted = false;

    private PartitionsToDelete(int totalCount) {
        this.totalCount = totalCount;
    }

    /**
     * Decrease the partition count of a topic to the given number of active partitions. The partitions with an
     * ID of {@code totalCount} or higher are deleted, starting with the highest ID.
     * <p>
     * The argument is the number of partitions that the topic keeps, as in
     * {@link NewPartitions#increaseTo(int)}. It is not the number of partitions to delete.
     *
     * @param totalCount The number of active partitions that the topic keeps.
     */
    public static PartitionsToDelete decreaseTo(int totalCount) {
        return new PartitionsToDelete(totalCount);
    }

    /**
     * Set whether partitions of a topic whose cleanup policy contains {@code compact} may be deleted. This
     * defaults to false: such a request fails with
     * {@link org.apache.kafka.common.errors.InvalidRequestException}, because deleting a partition of a
     * compacted topic permanently removes the latest value of every key that is stored in it.
     */
    public PartitionsToDelete allowCompacted(boolean allowCompacted) {
        this.allowCompacted = allowCompacted;
        return this;
    }

    /**
     * The number of active partitions that the topic keeps.
     */
    public int totalCount() {
        return totalCount;
    }

    /**
     * Whether partitions of a topic whose cleanup policy contains {@code compact} may be deleted.
     */
    public boolean allowCompacted() {
        return allowCompacted;
    }

    @Override
    public String toString() {
        return "(totalCount=" + totalCount + ", allowCompacted=" + allowCompacted + ")";
    }
}
