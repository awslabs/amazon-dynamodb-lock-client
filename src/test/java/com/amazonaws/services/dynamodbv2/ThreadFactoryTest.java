/*
 * Copyright 2026 Amazon.com, Inc. or its affiliates.
 * Licensed under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.amazonaws.services.dynamodbv2;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

import org.junit.Assume;
import org.junit.Test;

import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;

/**
 * Tests that every thread the client creates comes from the configured thread factory. Uses the plain JUnit runner
 * because PowerMockRunner reports skipped assumptions as errors.
 */
public class ThreadFactoryTest {
    private final DynamoDbClient dynamodb = mock(DynamoDbClient.class);

    @Test
    public void withThreadFactory_createsAndNamesHeartbeatSessionMonitorAndCallbackThreads() throws Exception {
        final List<Thread> createdThreads = runSessionMonitorCallback(Thread::new);

        assertEquals(3, createdThreads.size());
        assertTrue(createdThreads.get(0).getName().startsWith("dynamodb-lock-client-"));
        assertTrue(createdThreads.get(1).getName().endsWith("-sessionMonitor"));
        assertTrue(createdThreads.get(2).getName().endsWith("-sessionMonitorCallback"));
    }

    @Test
    public void withThreadFactory_whenVirtualThreadFactory_runsEveryThreadAsVirtualThread() throws Exception {
        final Method ofVirtual;
        try {
            ofVirtual = Thread.class.getMethod("ofVirtual");
        } catch (final NoSuchMethodException e) {
            Assume.assumeNoException("Virtual threads require JDK 21+", e);
            return;
        }
        // Thread.Builder exists only on JDK 21+ and this module compiles for Java 8, so build the factory reflectively.
        final Method factory = Class.forName("java.lang.Thread$Builder").getMethod("factory");
        final Method isVirtual = Thread.class.getMethod("isVirtual");

        final List<Thread> createdThreads = runSessionMonitorCallback((ThreadFactory) factory.invoke(ofVirtual.invoke(null)));

        assertEquals(3, createdThreads.size());
        for (final Thread thread : createdThreads) {
            assertTrue(thread.getName() + " should be virtual", (Boolean) isVirtual.invoke(thread));
        }
    }

    /**
     * Builds a client with a heartbeat thread through the public builder, acquires a lock with a session monitor, fails
     * every heartbeat so the lock enters the danger zone, and waits for the callback.
     *
     * @return the threads the client created, in creation order; the last one ran the callback
     */
    private List<Thread> runSessionMonitorCallback(final ThreadFactory threadFactory) throws Exception {
        final List<Thread> createdThreads = new CopyOnWriteArrayList<>();
        final AmazonDynamoDBLockClient client = new AmazonDynamoDBLockClient(AmazonDynamoDBLockClientOptions.builder(dynamodb, "locks")
            .withThreadFactory(runnable -> {
                final Thread thread = threadFactory.newThread(runnable);
                createdThreads.add(thread);
                return thread;
            })
            .withHeartbeatPeriod(20L)
            .withLeaseDuration(1000L)
            .withTimeUnit(TimeUnit.MILLISECONDS)
            .build());
        when(dynamodb.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().build());
        when(dynamodb.updateItem(any(UpdateItemRequest.class))).thenThrow(SdkClientException.builder().message("simulated outage").build());
        final CompletableFuture<Thread> callbackThread = new CompletableFuture<>();
        try {
            client.acquireLock(AcquireLockOptions.builder("pk")
                .withSessionMonitor(50L, Optional.of(() -> callbackThread.complete(Thread.currentThread())))
                .withTimeUnit(TimeUnit.MILLISECONDS)
                .build());

            final Thread callbackRunner = callbackThread.get(5, TimeUnit.SECONDS);
            assertEquals(createdThreads.get(createdThreads.size() - 1), callbackRunner);
        } finally {
            client.close();
        }
        return createdThreads;
    }
}
