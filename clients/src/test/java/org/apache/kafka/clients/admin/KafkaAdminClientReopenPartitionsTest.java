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

import org.apache.kafka.clients.NodeApiVersions;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicaAssignmentException;
import org.apache.kafka.common.message.CreatePartitionsRequestData;
import org.apache.kafka.common.message.CreatePartitionsRequestData.CreatePartitionsTopic;
import org.apache.kafka.common.message.CreatePartitionsResponseData;
import org.apache.kafka.common.message.CreatePartitionsResponseData.CreatePartitionsTopicResult;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.requests.CreatePartitionsRequest;
import org.apache.kafka.common.requests.CreatePartitionsResponse;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests of {@link Admin#createPartitions(Map)} as the way to reopen draining partitions. The API and the
 * request are unchanged; these tests cover what a caller relies on to cancel a drain.
 */
public class KafkaAdminClientReopenPartitionsTest extends KafkaAdminClientTestBase {

    @Test
    public void testIncreaseToWithoutAssignmentsLeavesTheAssignmentToTheController() {
        NewPartitions partitions = NewPartitions.increaseTo(10);

        assertEquals(10, partitions.totalCount());
        assertNull(partitions.assignments());
        assertEquals("(totalCount=10, newAssignments=null)", partitions.toString());
    }

    @Test
    public void testIncreaseToWithAnEmptyAssignmentListKeepsTheEmptyList() {
        // An empty list is different from no list: it asks for a reopen that creates no partition.
        NewPartitions partitions = NewPartitions.increaseTo(10, List.of());

        assertEquals(10, partitions.totalCount());
        assertNotNull(partitions.assignments());
        assertTrue(partitions.assignments().isEmpty());
        assertEquals("(totalCount=10, newAssignments=[])", partitions.toString());
    }

    @Test
    public void testReopenOnlyRequestSendsAnEmptyNonNullAssignmentList() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            List<CreatePartitionsRequestData> requests = new ArrayList<>();
            env.kafkaClient().prepareResponse(request -> {
                // Read the request back from its wire format, as the controller would.
                CreatePartitionsRequest createPartitions = (CreatePartitionsRequest) request;
                requests.add(CreatePartitionsRequest.parse(MessageUtil.toByteBufferAccessor(createPartitions.data(),
                    createPartitions.version()), createPartitions.version()).data());
                return true;
            }, response(result("orders", Errors.NONE)));

            // The example of the KIP: cancel the drain of "orders" without creating empty partitions.
            assertNull(env.adminClient().createPartitions(Map.of("orders", NewPartitions.increaseTo(10, List.of())))
                .all().get(10, TimeUnit.SECONDS));

            CreatePartitionsTopic topic = requests.get(0).topics().find("orders");
            assertEquals(10, topic.count());
            assertNotNull(topic.assignments(), "The empty list must reach the controller as an empty list, not as null");
            assertTrue(topic.assignments().isEmpty());
        }
    }

    @Test
    public void testRequestWithoutAssignmentsSendsNull() throws Exception {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            List<CreatePartitionsRequestData> requests = new ArrayList<>();
            env.kafkaClient().prepareResponse(request -> {
                CreatePartitionsRequest createPartitions = (CreatePartitionsRequest) request;
                requests.add(CreatePartitionsRequest.parse(MessageUtil.toByteBufferAccessor(createPartitions.data(),
                    createPartitions.version()), createPartitions.version()).data());
                return true;
            }, response(result("orders", Errors.NONE)));

            assertNull(env.adminClient().createPartitions(Map.of("orders", NewPartitions.increaseTo(10)))
                .all().get(10, TimeUnit.SECONDS));

            assertNull(requests.get(0).topics().find("orders").assignments());
        }
    }

    @Test
    public void testEmptyAndMissingAssignmentListsDifferOnEveryRequestVersion() {
        for (short version : ApiKeys.CREATE_PARTITIONS.allVersions()) {
            CreatePartitionsRequestData reopenOnly = new CreatePartitionsRequestData();
            reopenOnly.topics().add(new CreatePartitionsTopic().setName("orders").setCount(4).setAssignments(List.of()));
            CreatePartitionsRequestData automatic = new CreatePartitionsRequestData();
            automatic.topics().add(new CreatePartitionsTopic().setName("orders").setCount(4).setAssignments(null));

            CreatePartitionsRequestData parsedReopenOnly = CreatePartitionsRequest.parse(
                MessageUtil.toByteBufferAccessor(reopenOnly, version), version).data();
            CreatePartitionsRequestData parsedAutomatic = CreatePartitionsRequest.parse(
                MessageUtil.toByteBufferAccessor(automatic, version), version).data();

            assertNotNull(parsedReopenOnly.topics().find("orders").assignments(), "version " + version);
            assertTrue(parsedReopenOnly.topics().find("orders").assignments().isEmpty(), "version " + version);
            assertNull(parsedAutomatic.topics().find("orders").assignments(), "version " + version);
            assertFalse(parsedReopenOnly.equals(parsedAutomatic));
        }
    }

    @Test
    public void testReopenOnlyRequestFailsWithInvalidReplicaAssignmentWhenAPartitionWasRemoved() {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(response(result("orders", Errors.INVALID_REPLICA_ASSIGNMENT,
                "Partition 9 has been removed")));

            // The caller learns from the error that data was deleted, and nothing was changed.
            InvalidReplicaAssignmentException failure = TestUtils.assertFutureThrows(
                InvalidReplicaAssignmentException.class,
                env.adminClient().createPartitions(Map.of("orders", NewPartitions.increaseTo(10, List.of()))).all());
            assertEquals("Partition 9 has been removed", failure.getMessage());
        }
    }

    @Test
    public void testTargetThatDoesNotIncreaseTheActiveCountFailsWithInvalidPartitions() {
        try (AdminClientUnitTestEnv env = mockClientEnv()) {
            env.kafkaClient().setNodeApiVersions(NodeApiVersions.create());
            env.kafkaClient().prepareResponse(response(result("orders", Errors.INVALID_PARTITIONS,
                "The topic already has 7 active partitions")));

            InvalidPartitionsException failure = TestUtils.assertFutureThrows(InvalidPartitionsException.class,
                env.adminClient().createPartitions(Map.of("orders", NewPartitions.increaseTo(7))).all());
            assertEquals("The topic already has 7 active partitions", failure.getMessage());
        }
    }

    private static CreatePartitionsResponse response(CreatePartitionsTopicResult... results) {
        return new CreatePartitionsResponse(new CreatePartitionsResponseData().setResults(Arrays.asList(results)));
    }

    private static CreatePartitionsTopicResult result(String name, Errors error) {
        return result(name, error, null);
    }

    private static CreatePartitionsTopicResult result(String name, Errors error, String message) {
        return new CreatePartitionsTopicResult().setName(name).setErrorCode(error.code()).setErrorMessage(message);
    }
}
