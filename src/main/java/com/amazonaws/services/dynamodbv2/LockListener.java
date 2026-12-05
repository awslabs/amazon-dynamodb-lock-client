/*
 * Copyright 2019 Amazon.com, Inc. or its affiliates.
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

/**
 * Receives notifications about the lifecycle of locks held by an {@link AmazonDynamoDBLockClient}. All methods default to
 * doing nothing, so implementations only need to override the events they care about.
 * <p>
 * Methods are called synchronously on the thread that caused the event (for example the thread calling
 * {@link AmazonDynamoDBLockClient#acquireLock(AcquireLockOptions)} or the background heartbeat thread), so they should
 * return quickly. Anything a listener throws is caught and logged by the lock client and never propagated.
 */
public interface LockListener {
    /**
     * Called after this client has been granted a lock.
     *
     * @param lock the lock that was acquired
     */
    default void onAcquired(final LockItem lock) {
    }

    /**
     * Called after a heartbeat for a lock was successfully written to DynamoDB.
     *
     * @param lock the lock whose lease was extended
     */
    default void onHeartbeat(final LockItem lock) {
    }

    /**
     * Called when this client finds out that it no longer holds a lock it did not release.
     *
     * @param lock   the lock that was lost
     * @param reason why the lock was lost
     * @param cause  the exception that revealed the loss, or null if there was none
     */
    default void onLost(final LockItem lock, final LockLostReason reason, final Throwable cause) {
    }

    /**
     * Called after a lock was successfully released.
     *
     * @param lock    the lock that was released
     * @param deleted whether the lock item was deleted from the table, rather than marked as released
     */
    default void onReleased(final LockItem lock, final boolean deleted) {
    }
}
