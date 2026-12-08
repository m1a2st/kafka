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

import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.internals.KafkaFutureImpl;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/**
 * Tests of the {@code deletePartitions} methods of {@link Admin} that are not implemented by
 * {@link KafkaAdminClient}: the default one-argument overload and the delegation in {@link ForwardingAdmin}.
 */
class ForwardingAdminDeletePartitionsTest {

    @Test
    void testForwardingAdminDelegatesTheCallUnchanged() {
        Admin delegate = mock(Admin.class);
        Map<String, PartitionsToDelete> partitions = Map.of("orders", PartitionsToDelete.decreaseTo(7).allowCompacted(true));
        DeletePartitionsOptions options = new DeletePartitionsOptions().validateOnly(true).retryOnQuotaViolation(false);
        DeletePartitionsResult expected = result("orders");
        when(delegate.deletePartitions(partitions, options)).thenReturn(expected);

        try (ForwardingAdmin admin = forwardingAdmin(delegate)) {
            assertSame(expected, admin.deletePartitions(partitions, options));
        }

        verify(delegate).deletePartitions(partitions, options);
    }

    @Test
    void testOneArgumentOverloadOfForwardingAdminReachesTheDelegateWithDefaultOptions() {
        Admin delegate = mock(Admin.class);
        Map<String, PartitionsToDelete> partitions = Map.of("orders", PartitionsToDelete.decreaseTo(7));
        DeletePartitionsResult expected = result("orders");
        when(delegate.deletePartitions(eq(partitions), any(DeletePartitionsOptions.class))).thenReturn(expected);

        try (ForwardingAdmin admin = forwardingAdmin(delegate)) {
            assertSame(expected, admin.deletePartitions(partitions));
        }

        ArgumentCaptor<DeletePartitionsOptions> options = ArgumentCaptor.forClass(DeletePartitionsOptions.class);
        verify(delegate).deletePartitions(eq(partitions), options.capture());
        assertFalse(options.getValue().validateOnly());
        assertTrue(options.getValue().shouldRetryOnQuotaViolation());
        assertNull(options.getValue().timeoutMs());
    }

    @Test
    void testForwardingAdminDoesNotTouchTheDelegateOtherwise() {
        Admin delegate = mock(Admin.class);
        Map<String, PartitionsToDelete> partitions = new HashMap<>();
        DeletePartitionsOptions options = new DeletePartitionsOptions();

        ForwardingAdmin admin = forwardingAdmin(delegate);
        admin.deletePartitions(partitions, options);

        verify(delegate).deletePartitions(partitions, options);
        verifyNoMoreInteractions(delegate);
    }

    @Test
    void testOneArgumentOverloadIsADefaultMethodAndTheOtherIsAbstract() throws Exception {
        Method convenience = Admin.class.getMethod("deletePartitions", Map.class);
        Method full = Admin.class.getMethod("deletePartitions", Map.class, DeletePartitionsOptions.class);

        assertTrue(convenience.isDefault());
        assertTrue(Modifier.isAbstract(full.getModifiers()));
        assertSame(DeletePartitionsResult.class, convenience.getReturnType());
        assertSame(DeletePartitionsResult.class, full.getReturnType());
    }

    @Test
    void testImplementationsOverrideTheTwoArgumentMethod() throws Exception {
        for (Class<?> implementation : new Class<?>[] {KafkaAdminClient.class, ForwardingAdmin.class}) {
            Method method = implementation.getMethod("deletePartitions", Map.class, DeletePartitionsOptions.class);
            assertSame(implementation, method.getDeclaringClass());
            assertFalse(Modifier.isAbstract(method.getModifiers()));
        }
    }

    @Test
    void testMockAdminClientDoesNotImplementPartitionDeletionYet() {
        // Tests that need partition deletion have to supply their own Admin.
        try (MockAdminClient admin = new MockAdminClient()) {
            assertThrows(UnsupportedOperationException.class,
                () -> admin.deletePartitions(Map.of("orders", PartitionsToDelete.decreaseTo(1))));
            assertThrows(UnsupportedOperationException.class,
                () -> admin.deletePartitions(Map.of("orders", PartitionsToDelete.decreaseTo(1)),
                    new DeletePartitionsOptions().validateOnly(true)));
        }
    }

    private static ForwardingAdmin forwardingAdmin(Admin delegate) {
        // ForwardingAdmin creates its delegate with Admin.create, which the test replaces for that one call.
        Map<String, Object> configs = new HashMap<>();
        configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        try (MockedStatic<Admin> admin = mockStatic(Admin.class)) {
            admin.when(() -> Admin.create(configs)).thenReturn(delegate);
            return new ForwardingAdmin(configs);
        }
    }

    private static DeletePartitionsResult result(String topic) {
        KafkaFutureImpl<Void> future = new KafkaFutureImpl<>();
        future.complete(null);
        Map<String, KafkaFuture<Void>> futures = new HashMap<>();
        futures.put(topic, future);
        return new DeletePartitionsResult(futures);
    }
}
