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

/**
 * Where a partition ended when it was removed from its topic. The topic keeps this for every removed ID that has
 * not been created again, so that a recreated ID continues after the removed data: its offsets start at
 * {@code finalOffset} and its leader epochs at {@code finalLeaderEpoch + 1}.
 *
 * @param finalOffset      The log end offset of the partition when it was removed.
 * @param finalLeaderEpoch The leader epoch of the partition when it was removed.
 */
public record RemovedPartition(long finalOffset, int finalLeaderEpoch) {
    public RemovedPartition {
        if (finalOffset < 0) {
            throw new IllegalArgumentException("Invalid final offset " + finalOffset);
        }
    }

    /**
     * The first leader epoch of the partition that is created again with the removed ID.
     */
    public int nextStartLeaderEpoch() {
        return finalLeaderEpoch + 1;
    }
}
