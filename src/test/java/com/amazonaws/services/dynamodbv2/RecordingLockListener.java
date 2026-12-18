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

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A {@link LockListener} that records the events it receives, for use in tests.
 */
class RecordingLockListener implements LockListener {
    final List<String> events = new CopyOnWriteArrayList<>();
    final List<Throwable> lostCauses = new CopyOnWriteArrayList<>();

    @Override
    public void onAcquired(final LockItem lock) {
        this.events.add("acquired:" + lock.getPartitionKey());
    }

    @Override
    public void onHeartbeat(final LockItem lock) {
        this.events.add("heartbeat:" + lock.getPartitionKey());
    }

    @Override
    public void onLost(final LockItem lock, final LockLostReason reason, final Throwable cause) {
        this.events.add("lost:" + reason + ":" + lock.getPartitionKey());
        this.lostCauses.add(cause);
    }

    @Override
    public void onReleased(final LockItem lock, final boolean deleted) {
        this.events.add("released:" + deleted + ":" + lock.getPartitionKey());
    }
}
