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
package org.apache.kafka.clients.security;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.CreatePartitionsOptions;
import org.apache.kafka.clients.admin.DeletePartitionsOptions;
import org.apache.kafka.clients.admin.DeletePartitionsResult;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.PartitionsToDelete;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AccessControlEntryFilter;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.config.internals.BrokerSecurityConfigs;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.metadata.authorizer.StandardAuthorizer;
import org.apache.kafka.server.authorizer.Authorizer;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.server.config.ServerConfigs;

import org.junit.jupiter.api.Timeout;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.clients.PartitionDeletionTestUtils.assertFails;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.createTopic;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.decreaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.drainStates;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.increaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.reopenTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.validateDecreaseTo;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForActive;
import static org.apache.kafka.clients.PartitionDeletionTestUtils.waitForDrainStates;
import static org.apache.kafka.common.PartitionDrainState.NOT_DRAINING;
import static org.apache.kafka.common.PartitionDrainState.WRITE_GRACE;
import static org.apache.kafka.security.authorizer.AclEntry.WILDCARD_HOST;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The permissions of partition deletion: deleting partitions deletes data and needs what deleting the topic
 * needs, and cancelling a drain grows the topic and needs what creating partitions needs.
 * <p>
 * Clients of the cluster authenticate as one principal and the brokers as another, which is a super user.
 */
@ClusterTestDefaults(serverProperties = {
    @ClusterConfigProperty(key = StandardAuthorizer.SUPER_USERS_CONFIG, value = "Group:broker"),
    @ClusterConfigProperty(key = ServerConfigs.AUTHORIZER_CLASS_NAME_CONFIG, value = "org.apache.kafka.metadata.authorizer.StandardAuthorizer"),
    @ClusterConfigProperty(key = BrokerSecurityConfigs.PRINCIPAL_BUILDER_CLASS_CONFIG, value = "org.apache.kafka.clients.security.GroupAuthorizerIntegrationTest$GroupPrincipalBuilder"),
    @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
    @ClusterConfigProperty(key = "partition.drain.check.interval.ms", value = "200")
})
public class DeletePartitionsAuthorizerIntegrationTest {
    private static final KafkaPrincipal CLIENT_PRINCIPAL = new KafkaPrincipal("Group", "client");
    private static final long LONG_MS = 3600000L;

    private final Map<String, Set<AclOperation>> granted = new HashMap<>();

    /**
     * Allow the client principal exactly the given operations on the topic, in addition to nothing else.
     */
    private void allow(ClusterInstance cluster, String topic, AclOperation... operations) throws Exception {
        Set<AclOperation> wanted = Set.of(operations);
        Set<AclOperation> current = granted.computeIfAbsent(topic, name -> new HashSet<>());
        ResourcePattern resource = new ResourcePattern(ResourceType.TOPIC, topic, PatternType.LITERAL);
        Authorizer authorizer = cluster.controllers().values().stream()
            .filter(server -> server.authorizerPlugin().isDefined())
            .map(server -> server.authorizerPlugin().get().get()).findFirst().orElseThrow();

        List<AclBinding> added = wanted.stream().filter(operation -> !current.contains(operation))
            .map(operation -> new AclBinding(resource, entry(operation))).toList();
        for (var future : authorizer.createAcls(GroupAuthorizerIntegrationTest.ANONYMOUS_CONTEXT, added)) {
            future.toCompletableFuture().get(30, TimeUnit.SECONDS);
        }
        List<AclBindingFilter> removed = current.stream().filter(operation -> !wanted.contains(operation))
            .map(operation -> new AclBindingFilter(resource.toFilter(), entry(operation).toFilter())).toList();
        for (var future : authorizer.deleteAcls(GroupAuthorizerIntegrationTest.ANONYMOUS_CONTEXT, removed)) {
            future.toCompletableFuture().get(30, TimeUnit.SECONDS);
        }
        current.clear();
        current.addAll(wanted);
        // Every broker and controller enforces the same permissions before the test goes on.
        cluster.waitAcls(new AclBindingFilter(resource.toFilter(), AccessControlEntryFilter.ANY),
            wanted.stream().map(DeletePartitionsAuthorizerIntegrationTest::entry).toList());
    }

    private static AccessControlEntry entry(AclOperation operation) {
        return new AccessControlEntry(CLIENT_PRINCIPAL.toString(), WILDCARD_HOST, operation, AclPermissionType.ALLOW);
    }

    private static DeletePartitionsResult delete(Admin admin, String topic, int count, boolean validateOnly) {
        return admin.deletePartitions(Map.of(topic, PartitionsToDelete.decreaseTo(count)),
            new DeletePartitionsOptions().validateOnly(validateOnly));
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testDeletingPartitionsRequiresTopicDelete(ClusterInstance cluster) throws Exception {
        String topic = "authorization-delete";
        String unknown = "authorization-unknown";
        allow(cluster, topic, AclOperation.CREATE, AclOperation.DESCRIBE);
        try (Admin admin = cluster.admin()) {
            createTopic(admin, topic, 3, 1, LONG_MS, LONG_MS);

            // What allows to grow the topic or to change its configuration does not allow to delete its data.
            List<Set<AclOperation>> insufficient = List.of(
                Set.of(AclOperation.CREATE, AclOperation.DESCRIBE),
                Set.of(AclOperation.CREATE, AclOperation.DESCRIBE, AclOperation.ALTER),
                Set.of(AclOperation.CREATE, AclOperation.DESCRIBE, AclOperation.ALTER, AclOperation.ALTER_CONFIGS,
                    AclOperation.DESCRIBE_CONFIGS, AclOperation.WRITE, AclOperation.READ));
            for (Set<AclOperation> operations : insufficient) {
                allow(cluster, topic, operations.toArray(new AclOperation[0]));
                for (boolean validateOnly : List.of(true, false)) {
                    assertFails(TopicAuthorizationException.class, delete(admin, topic, 2, validateOnly).all());
                    // The failure does not depend on whether the request would be valid.
                    assertFails(TopicAuthorizationException.class, delete(admin, topic, 0, validateOnly).all());
                }
            }
            // A topic that does not exist looks the same to a principal that may not delete it.
            assertFails(TopicAuthorizationException.class, delete(admin, unknown, 1, false).all());
            cluster.ensureConsistentMetadata();
            assertEquals(Collections.nCopies(3, NOT_DRAINING), drainStates(admin, topic));

            allow(cluster, topic, AclOperation.CREATE, AclOperation.DELETE);
            validateDecreaseTo(admin, topic, 2);
            cluster.ensureConsistentMetadata();
            assertEquals(Collections.nCopies(3, NOT_DRAINING), drainStates(admin, topic));
            decreaseTo(admin, topic, 2);
            waitForDrainStates(admin, topic, NOT_DRAINING, NOT_DRAINING, WRITE_GRACE);

            // With the permission, the principal learns that the other topic does not exist.
            allow(cluster, unknown, AclOperation.DELETE);
            assertFails(UnknownTopicOrPartitionException.class, delete(admin, unknown, 1, false).all());
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testReopeningRequiresTopicAlter(ClusterInstance cluster) throws Exception {
        String topic = "authorization-reopen";
        allow(cluster, topic, AclOperation.CREATE, AclOperation.DELETE);
        try (Admin admin = cluster.admin()) {
            createTopic(admin, topic, 3, 1, LONG_MS, LONG_MS);
            decreaseTo(admin, topic, 1);
            waitForDrainStates(admin, topic, NOT_DRAINING, WRITE_GRACE, WRITE_GRACE);

            // The permission to delete does not include cancelling a drain, which is done by CreatePartitions.
            for (boolean validateOnly : List.of(true, false)) {
                assertFails(TopicAuthorizationException.class, admin.createPartitions(
                    Map.of(topic, NewPartitions.increaseTo(2)), new CreatePartitionsOptions().validateOnly(validateOnly)).all());
                assertFails(TopicAuthorizationException.class, admin.createPartitions(
                    Map.of(topic, NewPartitions.increaseTo(3, List.of())), new CreatePartitionsOptions().validateOnly(validateOnly)).all());
            }
            cluster.ensureConsistentMetadata();
            assertEquals(List.of(NOT_DRAINING, WRITE_GRACE, WRITE_GRACE), drainStates(admin, topic));

            allow(cluster, topic, AclOperation.CREATE, AclOperation.ALTER);
            reopenTo(admin, topic, 2);
            waitForDrainStates(admin, topic, NOT_DRAINING, NOT_DRAINING, WRITE_GRACE);
            increaseTo(admin, topic, 3);
            waitForActive(admin, topic, 3);

            // The principal that may reopen cannot start the drain again.
            assertFails(TopicAuthorizationException.class, delete(admin, topic, 1, false).all());
            cluster.ensureConsistentMetadata();
            assertEquals(Collections.nCopies(3, NOT_DRAINING), drainStates(admin, topic));
        }
    }

    @ClusterTest(metadataVersion = MetadataVersion.IBP_4_5_IV2)
    @Timeout(240)
    public void testTopicsOfOneRequestAreAuthorizedIndependently(ClusterInstance cluster) throws Exception {
        String allowed = "authorization-allowed";
        String denied = "authorization-denied";
        allow(cluster, allowed, AclOperation.CREATE, AclOperation.DELETE);
        allow(cluster, denied, AclOperation.CREATE, AclOperation.DESCRIBE);
        try (Admin admin = cluster.admin()) {
            createTopic(admin, allowed, 3, 1, LONG_MS, LONG_MS);
            createTopic(admin, denied, 3, 1, LONG_MS, LONG_MS);

            DeletePartitionsResult result = admin.deletePartitions(Map.of(
                allowed, PartitionsToDelete.decreaseTo(1),
                denied, PartitionsToDelete.decreaseTo(1)));
            result.values().get(allowed).get(30, TimeUnit.SECONDS);
            assertFails(TopicAuthorizationException.class, result.values().get(denied));
            assertFails(TopicAuthorizationException.class, result.all());

            waitForDrainStates(admin, allowed, NOT_DRAINING, WRITE_GRACE, WRITE_GRACE);
            cluster.ensureConsistentMetadata();
            assertEquals(Collections.nCopies(3, NOT_DRAINING), drainStates(admin, denied));
        }
    }
}
