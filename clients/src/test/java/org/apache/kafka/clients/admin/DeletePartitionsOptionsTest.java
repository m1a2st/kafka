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

import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DeletePartitionsOptionsTest {

    @Test
    void testDefaults() {
        DeletePartitionsOptions options = new DeletePartitionsOptions();

        assertFalse(options.validateOnly());
        assertTrue(options.shouldRetryOnQuotaViolation(), "Quota violations are retried unless the caller opts out");
        assertNull(options.timeoutMs(), "A null timeout selects the default API timeout of the client");
    }

    @Test
    void testValidateOnly() {
        DeletePartitionsOptions options = new DeletePartitionsOptions();

        assertSame(options, options.validateOnly(true));
        assertTrue(options.validateOnly());
        assertSame(options, options.validateOnly(false));
        assertFalse(options.validateOnly());
    }

    @Test
    void testRetryOnQuotaViolation() {
        DeletePartitionsOptions options = new DeletePartitionsOptions();

        assertSame(options, options.retryOnQuotaViolation(false));
        assertFalse(options.shouldRetryOnQuotaViolation());
        assertSame(options, options.retryOnQuotaViolation(true));
        assertTrue(options.shouldRetryOnQuotaViolation());
    }

    @Test
    void testInheritedTimeout() {
        DeletePartitionsOptions options = new DeletePartitionsOptions();

        // The inherited setter returns the subclass, so the options can be chained in any order.
        DeletePartitionsOptions returned = options.timeoutMs(1234);

        assertSame(options, returned);
        assertEquals(1234, options.timeoutMs());
        assertNull(options.timeoutMs(null).timeoutMs());
    }

    @Test
    void testOptionsAreIndependentOfEachOther() {
        DeletePartitionsOptions options = new DeletePartitionsOptions()
            .timeoutMs(10).validateOnly(true).retryOnQuotaViolation(false);

        assertEquals(10, options.timeoutMs());
        assertTrue(options.validateOnly());
        assertFalse(options.shouldRetryOnQuotaViolation());

        options.validateOnly(false);

        assertEquals(10, options.timeoutMs());
        assertFalse(options.shouldRetryOnQuotaViolation());
    }

    @Test
    void testPublicMethodsAreTheOnesOfTheKip() {
        Set<String> declared = new HashSet<>();
        for (Method method : DeletePartitionsOptions.class.getDeclaredMethods()) {
            if (Modifier.isPublic(method.getModifiers()) && !method.isSynthetic())
                declared.add(method.getName());
        }

        // The class declares no timeout override and no other option.
        assertEquals(Set.of("validateOnly", "retryOnQuotaViolation", "shouldRetryOnQuotaViolation"), declared);
        assertSame(AbstractOptions.class, DeletePartitionsOptions.class.getSuperclass());
    }

    @Test
    void testDefaultsMatchCreatePartitionsOptions() {
        CreatePartitionsOptions create = new CreatePartitionsOptions();
        DeletePartitionsOptions delete = new DeletePartitionsOptions();

        assertEquals(create.validateOnly(), delete.validateOnly());
        assertEquals(create.shouldRetryOnQuotaViolation(), delete.shouldRetryOnQuotaViolation());
        assertEquals(create.timeoutMs(), delete.timeoutMs());
    }
}
