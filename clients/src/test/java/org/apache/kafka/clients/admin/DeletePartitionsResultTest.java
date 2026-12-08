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
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Constructor;
import java.lang.reflect.Modifier;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DeletePartitionsResultTest {

    @Test
    void testValuesReturnsTheFutureOfEachTopic() {
        KafkaFutureImpl<Void> first = new KafkaFutureImpl<>();
        KafkaFutureImpl<Void> second = new KafkaFutureImpl<>();
        Map<String, KafkaFuture<Void>> futures = new HashMap<>();
        futures.put("first", first);
        futures.put("second", second);

        DeletePartitionsResult result = new DeletePartitionsResult(futures);

        assertEquals(2, result.values().size());
        assertSame(first, result.values().get("first"));
        assertSame(second, result.values().get("second"));
    }

    @Test
    void testAllCompletesWhenEveryTopicIsAccepted() throws Exception {
        KafkaFutureImpl<Void> first = new KafkaFutureImpl<>();
        KafkaFutureImpl<Void> second = new KafkaFutureImpl<>();
        DeletePartitionsResult result = new DeletePartitionsResult(Map.of("first", first, "second", second));
        KafkaFuture<Void> all = result.all();

        assertFalse(all.isDone());
        first.complete(null);
        assertFalse(all.isDone(), "One accepted topic does not complete the combined future");
        second.complete(null);

        assertTrue(all.isDone());
        assertNull(all.get());
    }

    @Test
    void testAllFailsWhenOneTopicFails() throws Exception {
        KafkaFutureImpl<Void> accepted = new KafkaFutureImpl<>();
        KafkaFutureImpl<Void> rejected = new KafkaFutureImpl<>();
        DeletePartitionsResult result = new DeletePartitionsResult(Map.of("accepted", accepted, "rejected", rejected));

        accepted.complete(null);
        rejected.completeExceptionally(new InvalidPartitionsException("too many"));

        assertEquals("too many", TestUtils.assertFutureThrows(InvalidPartitionsException.class, result.all()).getMessage());
        // The accepted topic stays accepted: the call is not transactional.
        assertNull(result.values().get("accepted").get());
        assertTrue(result.values().get("rejected").isCompletedExceptionally());
    }

    @Test
    void testAllFailsWhenEveryTopicFails() {
        KafkaFutureImpl<Void> first = new KafkaFutureImpl<>();
        KafkaFutureImpl<Void> second = new KafkaFutureImpl<>();
        DeletePartitionsResult result = new DeletePartitionsResult(Map.of("first", first, "second", second));

        first.completeExceptionally(new TopicAuthorizationException("denied"));
        second.completeExceptionally(new TopicAuthorizationException("denied"));

        TestUtils.assertFutureThrows(TopicAuthorizationException.class, result.all());
    }

    @Test
    void testAllOfNoTopicsIsComplete() throws Exception {
        DeletePartitionsResult result = new DeletePartitionsResult(Collections.emptyMap());

        assertTrue(result.values().isEmpty());
        assertTrue(result.all().isDone());
        assertNull(result.all().get());
    }

    @Test
    void testConstructorIsNotPublic() {
        // Callers obtain the result through Admin.
        for (Constructor<?> constructor : DeletePartitionsResult.class.getDeclaredConstructors())
            assertFalse(Modifier.isPublic(constructor.getModifiers()), constructor + " must not be public");
    }
}
