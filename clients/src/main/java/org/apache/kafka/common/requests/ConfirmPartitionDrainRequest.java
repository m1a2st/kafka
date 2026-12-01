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

package org.apache.kafka.common.requests;

import org.apache.kafka.common.message.ConfirmPartitionDrainRequestData;
import org.apache.kafka.common.message.ConfirmPartitionDrainResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.Readable;

public class ConfirmPartitionDrainRequest extends AbstractRequest {

    /**
     * The maximum number of partitions that a leader confirms in a single request.
     */
    public static final int MAX_PARTITIONS_PER_REQUEST = 2000;

    public static class Builder extends AbstractRequest.Builder<ConfirmPartitionDrainRequest> {

        private final ConfirmPartitionDrainRequestData data;

        public Builder(ConfirmPartitionDrainRequestData data) {
            super(ApiKeys.CONFIRM_PARTITION_DRAIN);
            this.data = data;
        }

        @Override
        public ConfirmPartitionDrainRequest build(short version) {
            return new ConfirmPartitionDrainRequest(data, version);
        }

        @Override
        public String toString() {
            return data.toString();
        }
    }

    private final ConfirmPartitionDrainRequestData data;

    public ConfirmPartitionDrainRequest(ConfirmPartitionDrainRequestData data, short version) {
        super(ApiKeys.CONFIRM_PARTITION_DRAIN, version);
        this.data = data;
    }

    @Override
    public AbstractResponse getErrorResponse(int throttleTimeMs, Throwable e) {
        return new ConfirmPartitionDrainResponse(
                new ConfirmPartitionDrainResponseData()
                        .setThrottleTimeMs(throttleTimeMs)
                        .setErrorCode(Errors.forException(e).code())
        );
    }

    @Override
    public ConfirmPartitionDrainRequestData data() {
        return data;
    }

    public static ConfirmPartitionDrainRequest parse(Readable readable, short version) {
        return new ConfirmPartitionDrainRequest(new ConfirmPartitionDrainRequestData(
                readable, version), version);
    }
}
