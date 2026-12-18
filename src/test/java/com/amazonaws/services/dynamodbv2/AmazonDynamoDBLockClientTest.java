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

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.powermock.api.mockito.PowerMockito.doThrow;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.mockito.PowerMockito.when;

import java.net.Inet4Address;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import com.amazonaws.services.dynamodbv2.model.LockCurrentlyUnavailableException;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import com.amazonaws.services.dynamodbv2.util.LockClientUtils;

import static com.amazonaws.services.dynamodbv2.AmazonDynamoDBLockClient
        .PK_EXISTS_AND_RVN_IS_THE_SAME_AND_IS_RELEASED_CONDITION;
import static com.amazonaws.services.dynamodbv2.AmazonDynamoDBLockClient.IS_RELEASED_PATH_EXPRESSION_VARIABLE;
import static com.amazonaws.services.dynamodbv2.AmazonDynamoDBLockClient.REMOVE_IS_RELEASED_UPDATE_EXPRESSION;
import static com.amazonaws.services.dynamodbv2.AmazonDynamoDBLockClient.RVN_VALUE_EXPRESSION_VARIABLE;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.amazonaws.services.dynamodbv2.model.LockNotGrantedException;
import com.amazonaws.services.dynamodbv2.model.LockTableDoesNotExistException;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkServiceException;
import software.amazon.awssdk.http.HttpStatusCode;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableResponse;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughputExceededException;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.ReturnValue;
import software.amazon.awssdk.services.dynamodb.model.TableDescription;
import software.amazon.awssdk.services.dynamodb.model.TableStatus;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;


/**
 * Unit tests for AmazonDynamoDBLockClient.
 *
 * @author <a href="mailto:amcp@amazon.com">Alexander Patrikalakis</a> 2017-07-13
 */
@RunWith(PowerMockRunner.class)
@PrepareForTest({AmazonDynamoDBLockClient.class, AmazonDynamoDBLockClientOptions.AmazonDynamoDBLockClientOptionsBuilder.class, AmazonDynamoDBLockClientTest.class})
public class AmazonDynamoDBLockClientTest {
    private static final String PARTITION_KEY = "pk";
    private DynamoDbClient dynamodb;
    @Before
    public void setup() {
        dynamodb = PowerMockito.mock(DynamoDbClient.class);
    }

    @Test
    public void releaseLock_whenRemoveKillSessionMonitorJoinInterrupted_swallowsInterruptedException()
        throws InterruptedException {
        setOwnerNameToUuid();
        Thread thread = spy(new Thread(() -> System.out.println("Running spied thread"), "my-spy-thread"));
        doThrow(new InterruptedException()).when(thread).join();
        //need this otherwise the background thread will start the thread in this frame
        AmazonDynamoDBLockClient lockClient = spy(
            new AmazonDynamoDBLockClient(getLockClientBuilder(threadName -> (runnable -> thread))
                    .build()));
        Map<String, AttributeValue> item = new HashMap<>(4);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s("oolala").build());
        item.put("leaseDuration", AttributeValue.builder().s("1").build());
        when(dynamodb.getItem(ArgumentMatchers.<GetItemRequest>any())).thenReturn(GetItemResponse.builder().item(item).build());
        LockItem lockItem = lockClient.acquireLock(AcquireLockOptions.builder(PARTITION_KEY)
                .withSessionMonitor(3001,
                    Optional.of(() -> System.out.println("monitored")))
                .withTimeUnit(TimeUnit.MILLISECONDS)
                .build());
        lockClient.releaseLock(lockItem);
    }

    @Test
    public void lockTableExists_whenTableIsUpdating_returnTrue() {
        when(dynamodb.describeTable(any(DescribeTableRequest.class))).thenReturn(DescribeTableResponse.builder().table(TableDescription.builder().tableStatus(TableStatus.UPDATING).build()).build());
        AmazonDynamoDBLockClient lockClient = getLockClient();
        assertTrue(lockClient.lockTableExists());
    }

    @Test
    public void lockTableExists_whenTableIsActive_returnTrue() {
        when(dynamodb.describeTable(any(DescribeTableRequest.class))).thenReturn(DescribeTableResponse.builder().table(TableDescription.builder().tableStatus(TableStatus.ACTIVE).build()).build());
        AmazonDynamoDBLockClient lockClient = getLockClient();
        assertTrue(lockClient.lockTableExists());
    }

    @Test
    public void lockTableExists_whenTableIsDeleting_returnFalse() {
        when(dynamodb.describeTable(any(DescribeTableRequest.class))).thenReturn(DescribeTableResponse.builder().table(TableDescription.builder().tableStatus(TableStatus.DELETING).build()).build());
        AmazonDynamoDBLockClient lockClient = getLockClient();
        assertFalse(lockClient.lockTableExists());
    }

    @Test
    public void lockTableExists_whenTableIsCreating_returnFalse() {
        when(dynamodb.describeTable(any(DescribeTableRequest.class))).thenReturn(DescribeTableResponse.builder().table(TableDescription.builder().tableStatus(TableStatus.CREATING).build()).build());
        AmazonDynamoDBLockClient lockClient = getLockClient();
        assertFalse(lockClient.lockTableExists());
    }

    @Test(expected = LockTableDoesNotExistException.class)
    public void assertLockTableExists_whenTableIsUpdating_returnTrue() {
        when(dynamodb.describeTable(any(DescribeTableRequest.class))).thenReturn(DescribeTableResponse.builder().table(TableDescription.builder().tableStatus(TableStatus.UPDATING).build()).build());
        when(dynamodb.describeTable(any(DescribeTableRequest.class))).thenThrow(SdkServiceException.builder().message("Exception was not a ResourceNotFoundException").build());
        AmazonDynamoDBLockClient lockClient = getLockClient();
        lockClient.assertLockTableExists();
    }

    @Test(expected = LockNotGrantedException.class)
    public void acquireLock_whenLockAlreadyExists_throwLockNotGrantedException() throws InterruptedException {
        setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        Map<String, AttributeValue> lockItem = new HashMap<>(3);
        lockItem.put("ownerName", AttributeValue.builder().s("owner").build());
        lockItem.put("leaseDuration", AttributeValue.builder().s("1").build());
        lockItem.put("recordVersionNumber", AttributeValue.builder().s("uuid").build());
        when(dynamodb.getItem(ArgumentMatchers.<GetItemRequest>any())).thenReturn(GetItemResponse.builder().item(lockItem).build());
        when(dynamodb.putItem(ArgumentMatchers.<PutItemRequest>any())).thenThrow(ConditionalCheckFailedException.builder().message("item existed").build());
        client.acquireLock(AcquireLockOptions.builder("asdf").build());
    }

    @Test(expected = LockNotGrantedException.class)
    public void acquireLock_whenProvisionedThroughputExceeds_throwLockNotGrantedException() throws InterruptedException {
        setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();

        Map<String, AttributeValue> item = new HashMap<>(4);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s("oolala").build());
        item.put("leaseDuration", AttributeValue.builder().s("1").build());
        when(dynamodb.getItem(Mockito.<GetItemRequest>any())).thenReturn(GetItemResponse.builder().item(item).build());
        when(dynamodb.putItem(Mockito.<PutItemRequest>any())).thenThrow(ProvisionedThroughputExceededException.builder()
                .message("Provisioned Throughput for the table exceeded").build());
        client.acquireLock(AcquireLockOptions.builder("asdf").build());
    }

    @Test(expected = IllegalArgumentException.class)
    public void acquireLock_whenLockAlreadyExists_throwIllegalArgumentException() throws InterruptedException {
        setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClientWithSortKey();
        Map<String, AttributeValue> additionalAttributes = new HashMap<>();
        additionalAttributes.put("sort", AttributeValue.builder().s("cool").build());
        client.acquireLock(AcquireLockOptions.builder("asdf")
            .withSortKey("sort")
            .withAdditionalAttributes(additionalAttributes).build());
    }

    @Test(expected = LockNotGrantedException.class)
    public void acquireLock_whenLockDoesNotExist_andWhenAcquireOnlyIfLockAlreadyExistsTrue_throwLockNotGrantedException() throws InterruptedException {
        setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        when(dynamodb.getItem(Mockito.<GetItemRequest>any())).thenReturn(GetItemResponse.builder().item(null).build());
        client.acquireLock(AcquireLockOptions.builder("asdf").withAcquireOnlyIfLockAlreadyExists(true).build());
    }

    @Test(expected = LockNotGrantedException.class)
    public void acquireLock_withAcquireOnlyIfLockAlreadyExistsTrue_releasedLockConditionalCheckFailure() throws InterruptedException {
        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        Map<String, AttributeValue> item = new HashMap<>(5);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s(uuid.toString()).build());
        item.put("leaseDuration", AttributeValue.builder().s("1").build());
        item.put("isReleased", AttributeValue.builder().bool(true).build());

        doAnswer((InvocationOnMock invocation) -> GetItemResponse.builder().item(item).build())
                .when(dynamodb).getItem(Mockito.<GetItemRequest>any());
        when(dynamodb.putItem(Mockito.<PutItemRequest>any())).thenThrow(ConditionalCheckFailedException.builder().message("item existed").build());
        client.acquireLock(AcquireLockOptions.builder("asdf").withAcquireOnlyIfLockAlreadyExists(true).build());
    }

    @Test
    public void acquireLock_withAcquireOnlyIfLockAlreadyExists_releasedLockGetsCreated() throws InterruptedException {
        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        Map<String, AttributeValue> item = new HashMap<>(5);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s(uuid.toString()).build());
        item.put("leaseDuration", AttributeValue.builder().s("1").build());
        item.put("isReleased", AttributeValue.builder().bool(true).build());
        when(dynamodb.getItem(Mockito.<GetItemRequest>any())).thenReturn(GetItemResponse.builder().item(item).build());
        LockItem lockItem = client.acquireLock(AcquireLockOptions.builder("asdf").withAcquireOnlyIfLockAlreadyExists(true).build());
        assertNotNull(lockItem);
        assertEquals("asdf", lockItem.getPartitionKey());
    }

    @Test
    public void acquireLock_withReentrant_doesNotFailIfHoldingLock() throws InterruptedException {
        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        Map<String, AttributeValue> item = new HashMap<>(5);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s(uuid.toString()).build());
        item.put("leaseDuration", AttributeValue.builder().s("1").build());
        Map<String, AttributeValue> differentRvn1 = new HashMap<>(item);
        differentRvn1.put("recordVersionNumber",
            AttributeValue.builder().s("uuid1").build());
        Map<String, AttributeValue> differentRvn2 = new HashMap<>(item);
        differentRvn2.put("recordVersionNumber",
            AttributeValue.builder().s("uuid2").build());
        when(dynamodb.getItem(Mockito.<GetItemRequest>any()))
            .thenReturn(GetItemResponse.builder().item(item).build())
            .thenReturn(GetItemResponse.builder().item(item).build())
            .thenReturn(GetItemResponse.builder().item(differentRvn1).build())
            .thenReturn(GetItemResponse.builder().item(differentRvn2).build());
        String partitionKey = "asdf";
        LockItem lockItem1 = client.acquireLock(AcquireLockOptions.builder(partitionKey).build());
        assertNotNull(lockItem1);
        assertEquals(partitionKey, lockItem1.getPartitionKey());

        LockItem lockItem2 = client.acquireLock(AcquireLockOptions.builder(partitionKey)
            .withReentrant(true).build());
        assertNotNull(lockItem2);
        assertEquals(partitionKey, lockItem2.getPartitionKey());
    }

    @Test
    public void acquireLock_withReentrantFalse_failsIfHoldingLock() throws InterruptedException {
        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        Map<String, AttributeValue> item = new HashMap<>(5);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s(uuid.toString()).build());
        item.put("leaseDuration", AttributeValue.builder().s("1").build());
        // After the first two reads, return a new rvn on every read to simulate a heartbeat that
        // keeps running. A fixed list of rvns ends by repeating the last one, so the lock looks
        // expired and acquireLock takes it whenever it polls once more before its wait time ends.
        AtomicInteger heartbeats = new AtomicInteger();
        when(dynamodb.getItem(Mockito.<GetItemRequest>any()))
            .thenReturn(GetItemResponse.builder().item(item).build())
            .thenReturn(GetItemResponse.builder().item(item).build())
            .thenAnswer(invocation -> {
                Map<String, AttributeValue> heartbeat = new HashMap<>(item);
                heartbeat.put("recordVersionNumber",
                    AttributeValue.builder().s("uuid" + heartbeats.incrementAndGet()).build());
                return GetItemResponse.builder().item(heartbeat).build();
            });
        String partitionKey = "asdf";
        LockItem lockItem1 = client.acquireLock(AcquireLockOptions.builder(partitionKey).build());
        assertNotNull(lockItem1);
        assertEquals(partitionKey, lockItem1.getPartitionKey());

        try {
            client.acquireLock(AcquireLockOptions.builder(partitionKey).build());
            fail("Expected acquireLock to throw.");
        } catch (LockNotGrantedException e) {
            assertTrue(e.getMessage().contains("Didn't acquire lock after sleeping for"));
        }
    }

    @Test
    public void acquireLock_whenLockAlreadyExistsAndIsNotReleased_andWhenHaveSleptForMinimumLeaseDurationTime_skipsAddingLeaseDuration()
        throws InterruptedException {
        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        Map<String, AttributeValue> item = new HashMap<>(4);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s(uuid.toString()).build());
        item.put("leaseDuration", AttributeValue.builder().s("1").build());

        Map<String, AttributeValue> differentItem = new HashMap<>(item);
        differentItem.put("recordVersionNumber", AttributeValue.builder().s("a different uuid").build());

        when(dynamodb.getItem(ArgumentMatchers.<GetItemRequest>any()))
            .thenReturn(GetItemResponse.builder().item(item).build())
            .thenReturn(GetItemResponse.builder().item(differentItem).build())
            .thenReturn(GetItemResponse.builder().item(differentItem).build());
        LockItem lockItem = client.acquireLock(AcquireLockOptions.builder("customer1")
            .withRefreshPeriod(800L)
            .withAdditionalTimeToWaitForLock(100000L)
            .withTimeUnit(TimeUnit.MILLISECONDS)
            .withDeleteLockOnRelease(false).build());
        assertNotNull(lockItem);
    }

    @Test(expected = LockNotGrantedException.class)
    public void acquireLock_withConsistentLockDataTrue_releasedLockConditionalCheckFailure() throws InterruptedException {
        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        Map<String, AttributeValue> item = new HashMap<>(5);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s(uuid.toString()).build());
        item.put("leaseDuration", AttributeValue.builder().s("1").build());
        item.put("isReleased", AttributeValue.builder().bool(true).build());
        doAnswer((InvocationOnMock invocation) -> GetItemResponse.builder().item(item).build())
                .when(dynamodb).getItem(Mockito.<GetItemRequest>any());
        when(dynamodb.putItem(Mockito.<PutItemRequest>any())).thenThrow(ConditionalCheckFailedException.builder().message("RVN constraint failed").build());
        client.acquireLock(AcquireLockOptions.builder("asdf").withAcquireReleasedLocksConsistently(true).build());
    }

    @Test
    public void acquireLock_withNotUpdateRecordAndConsistentLockDataTrue_releasedLockGetsCreated() throws InterruptedException {
        AmazonDynamoDBLockClient client = getLockClient();
        Map<String, AttributeValue> item = new HashMap<>(5);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s("a specific rvn").build());
        item.put("leaseDuration", AttributeValue.builder().s("1").build());
        item.put("isReleased", AttributeValue.builder().bool(true).build());
        when(dynamodb.getItem(Mockito.<GetItemRequest>any())).thenReturn(GetItemResponse.builder().item(item).build());
        LockItem lockItem = client.acquireLock(AcquireLockOptions.builder("asdf").withAcquireReleasedLocksConsistently(true).withUpdateExistingLockRecord
                (false).build());
        assertNotNull(lockItem);
        assertEquals("asdf", lockItem.getPartitionKey());
        ArgumentCaptor<PutItemRequest> putItemCaptor = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(dynamodb).putItem(putItemCaptor.capture());
        PutItemRequest putItemRequest = putItemCaptor.getValue();
        assertEquals(PK_EXISTS_AND_RVN_IS_THE_SAME_AND_IS_RELEASED_CONDITION, putItemRequest.conditionExpression());
        assertEquals("a specific rvn", putItemRequest.expressionAttributeValues().get(RVN_VALUE_EXPRESSION_VARIABLE).s());
    }

    @Test
    public void acquireLock_withUpdateRecordAndConsistentLockDataTrue_releasedLockGetsCreated() throws InterruptedException {
        AmazonDynamoDBLockClient client = getLockClient();
        Map<String, AttributeValue> item = new HashMap<>(5);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s("a specific rvn").build());
        item.put("leaseDuration", AttributeValue.builder().s("1").build());
        item.put("isReleased", AttributeValue.builder().bool(true).build());
        when(dynamodb.getItem(Mockito.<GetItemRequest>any())).thenReturn(GetItemResponse.builder().item(item).build());
        LockItem lockItem = client.acquireLock(AcquireLockOptions.builder("asdf").withAcquireReleasedLocksConsistently(true).withUpdateExistingLockRecord
                (true).build());
        assertNotNull(lockItem);
        assertEquals("asdf", lockItem.getPartitionKey());
        ArgumentCaptor<UpdateItemRequest> updateItemCaptor = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(dynamodb).updateItem(updateItemCaptor.capture());
        UpdateItemRequest updateItemRequest = updateItemCaptor.getValue();
        assertEquals(PK_EXISTS_AND_RVN_IS_THE_SAME_AND_IS_RELEASED_CONDITION, updateItemRequest.conditionExpression());
        assertEquals("a specific rvn", updateItemRequest.expressionAttributeValues().get(RVN_VALUE_EXPRESSION_VARIABLE).s());
    }

    /*
     * Test case that tests that the lock was successfully acquired when the lock does not exist in the table.
     */
    @Test
    public void acquireLock_whenLockNotExists_andSkipBlockingWaitIsTurnedOn()
        throws InterruptedException {
        AmazonDynamoDBLockClient client = getLockClient();

        when(dynamodb.getItem(Mockito.<GetItemRequest>any())).thenReturn(GetItemResponse.builder().item(null).build());

        LockItem lockItem = client.acquireLock(AcquireLockOptions.builder("customer1")
            .withShouldSkipBlockingWait(true)
            .withDeleteLockOnRelease(false).build());
        Assert.assertNotNull("Failed to get lock item, when the lock is not present in the db", lockItem);
    }

    /*
     * Test case that tests that the lock was successfully acquired when the lock exist in the table and the lock has
     * past the lease duration. This is for cases where the first owner(host) who acquired the lock abruptly died
     * without releasing the lock before the expiry of the lease duration.
     */
    @Test
    public void acquireLock_whenLockExistsAndIsExpired_andSkipBlockingWaitIsTurnedOn()
        throws InterruptedException {
        AmazonDynamoDBLockClient client = getLockClient();
        UUID uuid = setOwnerNameToUuid();
        Map<String, AttributeValue> item = new HashMap<>(5);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s(uuid.toString()).build());
        item.put("leaseDuration", AttributeValue.builder().s("1").build());
        item.put("isReleased", AttributeValue.builder().bool(true).build());
        when(dynamodb.getItem(Mockito.<GetItemRequest>any()))
            .thenReturn(GetItemResponse.builder().item(item).build())
            .thenReturn(GetItemResponse.builder().build());
        LockItem lockItem = client.acquireLock(AcquireLockOptions.builder("customer1")
            .withShouldSkipBlockingWait(true)
            .withDeleteLockOnRelease(false).build());
        Assert.assertNotNull("Failed to get lock item, when the lock is not present in the db", lockItem);
    }
    /*
     * Test case for the scenario, where the lock is being held by the first owner and the lock duration has not past
     * the lease duration. In this case, We should expect a LockAlreadyOwnedException when shouldSkipBlockingWait is set.
     */
    @Test(expected = LockCurrentlyUnavailableException.class)
    public void acquireLock_whenLockAlreadyExistsAndIsNotReleased_andSkipBlockingWait_throwsAlreadyOwnedException()
        throws InterruptedException {
        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        Map<String, AttributeValue> item = new HashMap<>(5);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s(uuid.toString()).build());
        item.put("leaseDuration", AttributeValue.builder().s("100000").build());
        when(dynamodb.getItem(Mockito.<GetItemRequest>any()))
            .thenReturn(GetItemResponse.builder().item(item).build())
            .thenReturn(GetItemResponse.builder().build());
        AcquireLockOptions acquireLockOptions = AcquireLockOptions.builder("customer1")
            .withShouldSkipBlockingWait(true)
            .withDeleteLockOnRelease(false).build();
        client.acquireLock(acquireLockOptions);
    }

    @Test
    public void tryAcquireLock_whenLockAlreadyExistsAndIsNotReleased_andSkipBlockingWait_returnsEmpty()
        throws InterruptedException {
        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        Map<String, AttributeValue> item = new HashMap<>(5);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s(uuid.toString()).build());
        item.put("leaseDuration", AttributeValue.builder().s("100000").build());
        when(dynamodb.getItem(Mockito.<GetItemRequest>any()))
            .thenReturn(GetItemResponse.builder().item(item).build());
        AcquireLockOptions acquireLockOptions = AcquireLockOptions.builder("customer1")
            .withShouldSkipBlockingWait(true)
            .withDeleteLockOnRelease(false).build();

        Optional<LockItem> lockItem = client.tryAcquireLock(acquireLockOptions);

        assertFalse(lockItem.isPresent());
    }

    @Test(expected = LockCurrentlyUnavailableException.class)
    public void acquireLock_whenExpiredCachedLockIsConcurrentlyAcquired_andSkipBlockingWait_throwsUnavailable()
        throws InterruptedException {
        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        Map<String, AttributeValue> item = new HashMap<>(5);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s(uuid.toString()).build());
        item.put("leaseDuration", AttributeValue.builder().s("1").build());
        when(dynamodb.getItem(Mockito.<GetItemRequest>any()))
            .thenReturn(GetItemResponse.builder().item(item).build())
            .thenReturn(GetItemResponse.builder().item(item).build());
        doThrow(ConditionalCheckFailedException.builder().message("lost race").build())
            .when(dynamodb).putItem(Mockito.<PutItemRequest>any());
        AcquireLockOptions acquireLockOptions = AcquireLockOptions.builder("customer1")
            .withShouldSkipBlockingWait(true)
            .withDeleteLockOnRelease(false).build();

        try {
            client.acquireLock(acquireLockOptions);
        } catch (LockCurrentlyUnavailableException e) {
            // This is expected on the first observation, before the cached item expires.
        }

        Thread.sleep(2);
        client.acquireLock(acquireLockOptions);
    }

    @Test(expected = LockCurrentlyUnavailableException.class)
    public void acquireLock_whenExpiredCachedLockIsConcurrentlyUpdated_andSkipBlockingWait_throwsUnavailable()
        throws InterruptedException {
        AmazonDynamoDBLockClient client = getLockClient();
        Map<String, AttributeValue> item = new HashMap<>(5);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s("rvn-1").build());
        item.put("leaseDuration", AttributeValue.builder().s("1").build());
        when(dynamodb.getItem(Mockito.<GetItemRequest>any()))
            .thenReturn(GetItemResponse.builder().item(item).build())
            .thenReturn(GetItemResponse.builder().item(item).build());
        doThrow(ConditionalCheckFailedException.builder().message("lost race").build())
            .when(dynamodb).updateItem(Mockito.<UpdateItemRequest>any());
        AcquireLockOptions acquireLockOptions = AcquireLockOptions.builder("customer1")
            .withShouldSkipBlockingWait(true)
            .withUpdateExistingLockRecord(true)
            .withDeleteLockOnRelease(false).build();

        try {
            client.acquireLock(acquireLockOptions);
        } catch (LockCurrentlyUnavailableException e) {
            // This is expected on the first observation, before the cached item expires.
        }

        Thread.sleep(2);
        client.acquireLock(acquireLockOptions);
    }

    @Test
    public void acquireLock_whenExpiredCachedLockIsUpdated_andUpdateExistingLockRecord_removesIsReleased()
        throws InterruptedException {
        AmazonDynamoDBLockClient client = getLockClient();
        Map<String, AttributeValue> item = new HashMap<>(5);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s("rvn-1").build());
        item.put("leaseDuration", AttributeValue.builder().s("1").build());
        when(dynamodb.getItem(Mockito.<GetItemRequest>any()))
            .thenReturn(GetItemResponse.builder().item(item).build())
            .thenReturn(GetItemResponse.builder().item(item).build());
        AcquireLockOptions acquireLockOptions = AcquireLockOptions.builder("customer1")
            .withShouldSkipBlockingWait(true)
            .withUpdateExistingLockRecord(true)
            .withDeleteLockOnRelease(false).build();

        try {
            client.acquireLock(acquireLockOptions);
        } catch (LockCurrentlyUnavailableException e) {
            // This is expected on the first observation, before the cached item expires.
        }

        Thread.sleep(2);
        client.acquireLock(acquireLockOptions);

        ArgumentCaptor<UpdateItemRequest> updateItemCaptor = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(dynamodb).updateItem(updateItemCaptor.capture());
        UpdateItemRequest updateItemRequest = updateItemCaptor.getValue();
        assertTrue(updateItemRequest.updateExpression().contains(REMOVE_IS_RELEASED_UPDATE_EXPRESSION.trim()));
        assertEquals("isReleased", updateItemRequest.expressionAttributeNames().get(IS_RELEASED_PATH_EXPRESSION_VARIABLE));
    }

    @Test
    public void acquireLock_whenRecordVersionChangesAfterCachedObservation_andSkipBlockingWait_observesNewVersionBeforeAcquiring()
        throws InterruptedException {
        AmazonDynamoDBLockClient client = getLockClient();
        Map<String, AttributeValue> firstItem = new HashMap<>(5);
        firstItem.put("customer", AttributeValue.builder().s("customer1").build());
        firstItem.put("ownerName", AttributeValue.builder().s("foobar").build());
        firstItem.put("recordVersionNumber", AttributeValue.builder().s("rvn-1").build());
        firstItem.put("leaseDuration", AttributeValue.builder().s("1").build());
        Map<String, AttributeValue> secondItem = new HashMap<>(5);
        secondItem.put("customer", AttributeValue.builder().s("customer1").build());
        secondItem.put("ownerName", AttributeValue.builder().s("foobar").build());
        secondItem.put("recordVersionNumber", AttributeValue.builder().s("rvn-2").build());
        secondItem.put("leaseDuration", AttributeValue.builder().s("1").build());
        when(dynamodb.getItem(Mockito.<GetItemRequest>any()))
            .thenReturn(GetItemResponse.builder().item(firstItem).build())
            .thenReturn(GetItemResponse.builder().item(secondItem).build())
            .thenReturn(GetItemResponse.builder().item(secondItem).build());
        AcquireLockOptions acquireLockOptions = AcquireLockOptions.builder("customer1")
            .withShouldSkipBlockingWait(true)
            .withDeleteLockOnRelease(false).build();

        try {
            client.acquireLock(acquireLockOptions);
        } catch (LockCurrentlyUnavailableException e) {
            // This is expected on the first observation.
        }

        Thread.sleep(2);
        try {
            client.acquireLock(acquireLockOptions);
        } catch (LockCurrentlyUnavailableException e) {
            // The changed record version number should reset the stale observation.
        }

        Thread.sleep(2);
        LockItem lockItem = client.acquireLock(acquireLockOptions);
        Assert.assertNotNull("Failed to get lock item after observing the same record version long enough", lockItem);
    }

    /*
     * Test case for the scenario, where the lock is being held by the first owner and the lock duration has not past
     * the lease duration. In this case, We should expect a LockAlreadyOwnedException when shouldSkipBlockingWait is set.
     * But if we try again later, we should get the lock.
     */
    @Test
    public void acquireLock_whenLockAlreadyExistsAndIsNotReleased_andSkipBlockingWait_eventuallyGetsTheLock()
        throws InterruptedException {
        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        Map<String, AttributeValue> item = new HashMap<>(5);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s(uuid.toString()).build());
        item.put("leaseDuration", AttributeValue.builder().s("100").build());
        when(dynamodb.getItem(Mockito.<GetItemRequest>any()))
            .thenReturn(GetItemResponse.builder().item(item).build())
            .thenReturn(GetItemResponse.builder().item(item).build());
        AcquireLockOptions acquireLockOptions = AcquireLockOptions.builder("customer1")
            .withShouldSkipBlockingWait(true)
            .withDeleteLockOnRelease(false).build();

        try {
            client.acquireLock(acquireLockOptions);
        } catch (LockCurrentlyUnavailableException e) {
            // This is expected
        } catch (RuntimeException e) {
            Assert.fail("Expected LockCurrentlyUnavailableException, but got " + e.getClass().getName());
        }

        // Now wait for the TTL to expire and try to acquire the lock again
        Thread.sleep(101);
        LockItem lockItem = client.acquireLock(acquireLockOptions);
        Assert.assertNotNull("Failed to get lock item, when the lock is not present in the db", lockItem);
    }

    @Test(expected = IllegalArgumentException.class)
    public void sendHeartbeat_whenDeleteDataTrueAndDataNotNull_throwsIllegalArgumentException() {
        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        LockItem item = new LockItem(client, "a", Optional.empty(), Optional.of(ByteBuffer.wrap("data".getBytes())),
            false, uuid.toString(), 1L, 2L, "rvn", false,
            Optional.empty(), null);
        client.sendHeartbeat(SendHeartbeatOptions.builder(item).withDeleteData(true).withData(ByteBuffer.wrap("data".getBytes())).build());
    }

    @Test(expected = LockNotGrantedException.class)
    public void sendHeartbeat_whenExpired_throwsLockNotGrantedException() {
        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        long lastUpdatedTimeInMilliseconds = 2l;
        LockItem item = new LockItem(client, "a", Optional.empty(), Optional.of(ByteBuffer.wrap("data".getBytes())),
            false, uuid.toString(), 1L, lastUpdatedTimeInMilliseconds,
            "rvn", false, Optional.empty(), null);
        client.sendHeartbeat(SendHeartbeatOptions.builder(item).withDeleteData(null).withData(ByteBuffer.wrap("data".getBytes())).build());
    }

    @Test(expected = LockNotGrantedException.class)
    public void sendHeartbeat_whenNotExpiredAndDifferentOwner_throwsLockNotGrantedException() {
        setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        long lastUpdatedTimeInMilliseconds = Long.MAX_VALUE;
        LockItem item = new LockItem(client, "a", Optional.empty(), Optional.of(ByteBuffer.wrap("data".getBytes())),
            false, "different owner", 1L, lastUpdatedTimeInMilliseconds,
            "rvn", false, Optional.empty(), null);
        client.sendHeartbeat(SendHeartbeatOptions.builder(item).withDeleteData(null).withData(ByteBuffer.wrap("data".getBytes())).build());
    }

    @Test(expected = LockNotGrantedException.class)
    public void sendHeartbeat_whenNotExpired_andSameOwner_releasedTrue_throwsLockNotGrantedException() {
        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        long lastUpdatedTimeInMilliseconds = Long.MAX_VALUE;
        LockItem item = new LockItem(client, "a", Optional.empty(), Optional.of(ByteBuffer.wrap("data".getBytes())),
            false, uuid.toString(), 1L, lastUpdatedTimeInMilliseconds,
            "rvn", true, Optional.empty(), null);
        client.sendHeartbeat(SendHeartbeatOptions.builder(item).withDeleteData(null).withData(ByteBuffer.wrap("data".getBytes())).build());
    }

    @Test
    public void sendHeartbeat_whenNotExpired_andSameOwner_releasedFalse_setsRequestMetricCollector() {
        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        long lastUpdatedTimeInMilliseconds = Long.MAX_VALUE;
        LockItem item = new LockItem(client, "a", Optional.empty(), Optional.of(ByteBuffer.wrap("data".getBytes())),
            false, uuid.toString(), 1L, lastUpdatedTimeInMilliseconds,
            "rvn", false, Optional.empty(), null);
        client.sendHeartbeat(SendHeartbeatOptions.builder(item)
            .withDeleteData(null)
            .withData(ByteBuffer.wrap("data".getBytes()))
            .build());
    }

    @Test
    public void sendHeartbeat_whenNotExpired_andSameOwner_releasedFalse_deleteDataFalse_updatesData() {
        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        long lastUpdatedTimeInMilliseconds = Long.MAX_VALUE;
        String partitionKey = "partition_key";
        LockItem item = new LockItem(client, partitionKey, Optional.empty(), Optional.of(ByteBuffer.wrap("data1".getBytes())),
            false, uuid.toString(), 1L, lastUpdatedTimeInMilliseconds,
            "rvn", false, Optional.empty(), null);
        assertTrue(item.getData().isPresent());
        ByteBuffer updated = ByteBuffer.wrap("data2".getBytes());
        client.sendHeartbeat(SendHeartbeatOptions.builder(item)
            .withDeleteData(null)
            .withData(updated)
            .build());
        assertTrue(item.getData().isPresent());
        assertEquals(updated, item.getData().get());
    }

    @Test
    public void sendHeartbeat_whenServiceUnavailable_andHoldLockOnServiceUnavailableFalse_thenDoNotUpdateLookupTime() throws LockNotGrantedException {
        AwsServiceException serviceUnavailableException = AwsServiceException.builder().message("Service Unavailable.")
                .awsErrorDetails(AwsErrorDetails.builder().sdkHttpResponse(SdkHttpResponse.builder().statusCode(HttpStatusCode.SERVICE_UNAVAILABLE).build()).build()).build();
        when(dynamodb.updateItem(Mockito.<UpdateItemRequest>any())).thenThrow(serviceUnavailableException);

        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = new AmazonDynamoDBLockClient(getLockClientBuilder(null).withHoldLockOnServiceUnavailable(false).build());

        long lastUpdatedTimeInMilliseconds = LockClientUtils.INSTANCE.millisecondTime();
        LockItem item = new LockItem(client, "a", Optional.empty(), Optional.of(ByteBuffer.wrap("data".getBytes())),
                false, uuid.toString(), 10000L, lastUpdatedTimeInMilliseconds,
                "rvn", false, Optional.empty(), null);

        AwsServiceException amazonServiceException = null;
        try {
            client.sendHeartbeat(SendHeartbeatOptions.builder(item).build());
        } catch (AwsServiceException e) {
            amazonServiceException = e;
        }

        assertEquals(serviceUnavailableException, amazonServiceException);
        assertEquals(lastUpdatedTimeInMilliseconds, item.getLookupTime());
    }

    @Test
    public void sendHeartbeat_whenServiceUnavailable_andHoldLockOnServiceUnavailableTrue_thenUpdateLookupTimeUsingUpdateLookUpTimeMethod() throws LockNotGrantedException, InterruptedException {
        AwsServiceException serviceUnavailableException = AwsServiceException.builder().message("Service Unavailable.")
                .awsErrorDetails(AwsErrorDetails.builder().sdkHttpResponse(SdkHttpResponse.builder().statusCode(HttpStatusCode.SERVICE_UNAVAILABLE).build()).build()).build();
        when(dynamodb.updateItem(Mockito.<UpdateItemRequest>any())).thenThrow(serviceUnavailableException);

        UUID uuid = setOwnerNameToUuid();
        long leaseDuration = 10000L;
        AmazonDynamoDBLockClient client = new AmazonDynamoDBLockClient(getLockClientBuilder(null)
                .withLeaseDuration(leaseDuration).withHoldLockOnServiceUnavailable(true).build());

        String recordVersionNumber = "rvn";
        long lastUpdatedTimeInMilliseconds = LockClientUtils.INSTANCE.millisecondTime();
        LockItem lockItem = new LockItem(client, "a", Optional.empty(), Optional.of(ByteBuffer.wrap("data".getBytes())),
                false, uuid.toString(), leaseDuration, lastUpdatedTimeInMilliseconds,
                recordVersionNumber, false, Optional.empty(), null);

        // Setting up a spy mock to inspect the method on lockItem object created above
        LockItem lockItemSpy = PowerMockito.spy(lockItem);

        Thread.sleep(1L); // This is to make sure that the lookup time has a higher value
        client.sendHeartbeat(SendHeartbeatOptions.builder(lockItemSpy).build());

        assertTrue(lockItemSpy.getLookupTime() > lastUpdatedTimeInMilliseconds);
        verify(lockItemSpy, times(1)).updateLookUpTime(anyLong());
        verify(lockItemSpy, times(0)).updateRecordVersionNumber(anyString(), anyLong(), anyLong());
    }

    @Test
    public void sendHeartbeat_whenServiceExceptionHasNoErrorDetails_andHoldLockOnServiceUnavailableTrue_thenThrowsOriginalException() {
        AwsServiceException serviceException = AwsServiceException.builder().message("Service exception without error details").build();
        when(dynamodb.updateItem(Mockito.<UpdateItemRequest>any())).thenThrow(serviceException);

        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = new AmazonDynamoDBLockClient(getLockClientBuilder(null)
                .withHoldLockOnServiceUnavailable(true).build());

        long lastUpdatedTimeInMilliseconds = LockClientUtils.INSTANCE.millisecondTime();
        LockItem item = new LockItem(client, "a", Optional.empty(), Optional.of(ByteBuffer.wrap("data".getBytes())),
                false, uuid.toString(), 10000L, lastUpdatedTimeInMilliseconds,
                "rvn", false, Optional.empty(), null);

        AwsServiceException thrownException = null;
        try {
            client.sendHeartbeat(SendHeartbeatOptions.builder(item).build());
            fail("expected AwsServiceException");
        } catch (AwsServiceException e) {
            thrownException = e;
        }

        assertEquals(serviceException, thrownException);
        assertEquals(lastUpdatedTimeInMilliseconds, item.getLookupTime());
    }

    @Test
    public void sendHeartbeat_afterReleaseWithoutDelete_throwsLockNotGrantedExceptionAndDoesNotUpdateDynamoDbAgain() {
        UUID uuid = setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        long lastUpdatedTimeInMilliseconds = LockClientUtils.INSTANCE.millisecondTime();
        LockItem item = new LockItem(client, "a", Optional.empty(), Optional.of(ByteBuffer.wrap("data".getBytes())),
            false, uuid.toString(), 10000L, lastUpdatedTimeInMilliseconds,
            "rvn", false, Optional.empty(), null);

        assertTrue(client.releaseLock(ReleaseLockOptions.builder(item).withDeleteLock(false).build()));
        assertTrue(item.isReleased());

        try {
            client.sendHeartbeat(SendHeartbeatOptions.builder(item).build());
            fail("expected LockNotGrantedException");
        } catch (LockNotGrantedException expected) {
        }

        verify(dynamodb, times(1)).updateItem(ArgumentMatchers.<UpdateItemRequest>any());
    }

    @Test
    public void close_whenReleasingOneLockFails_releasesRemainingLocks() throws Exception {
        setOwnerNameToUuid();
        AmazonDynamoDBLockClient client = getLockClient();
        when(dynamodb.getItem(ArgumentMatchers.<GetItemRequest>any())).thenReturn(GetItemResponse.builder().build());
        client.acquireLock(AcquireLockOptions.builder("lock1").build());
        client.acquireLock(AcquireLockOptions.builder("lock2").build());

        when(dynamodb.deleteItem(ArgumentMatchers.<DeleteItemRequest>any()))
            .thenThrow(SdkClientException.builder().message("network failure").build())
            .thenReturn(null);

        client.close();

        verify(dynamodb, times(2)).deleteItem(ArgumentMatchers.<DeleteItemRequest>any());
    }

    @Test
    public void sendHeartbeat_whenLockIsExpired_stopsSessionMonitorThread() throws Exception {
        setOwnerNameToUuid();
        List<Thread> createdThreads = new ArrayList<>();
        AmazonDynamoDBLockClient client = new AmazonDynamoDBLockClient(
            getLockClientBuilder(recordingThreadCreator(createdThreads)).build());
        when(dynamodb.getItem(ArgumentMatchers.<GetItemRequest>any())).thenReturn(GetItemResponse.builder().build());
        LockItem lockItem = client.acquireLock(sessionMonitorOptions());

        assertEquals(1, createdThreads.size());
        Thread monitorThread = createdThreads.get(0);
        assertTrue(monitorThread.isAlive());

        lockItem.updateLookUpTime(LockClientUtils.INSTANCE.millisecondTime() - 20000L); //lease duration is 10000 ms
        try {
            client.sendHeartbeat(lockItem);
            fail("expected LockNotGrantedException");
        } catch (LockNotGrantedException expected) {
        }

        assertFalse(monitorThread.isAlive());
        client.close();
    }

    @Test
    public void sendHeartbeat_whenLockIsStolen_stopsSessionMonitorThread() throws Exception {
        setOwnerNameToUuid();
        List<Thread> createdThreads = new ArrayList<>();
        AmazonDynamoDBLockClient client = new AmazonDynamoDBLockClient(
            getLockClientBuilder(recordingThreadCreator(createdThreads)).build());
        when(dynamodb.getItem(ArgumentMatchers.<GetItemRequest>any())).thenReturn(GetItemResponse.builder().build());
        LockItem lockItem = client.acquireLock(sessionMonitorOptions());

        assertEquals(1, createdThreads.size());
        Thread monitorThread = createdThreads.get(0);
        assertTrue(monitorThread.isAlive());

        when(dynamodb.updateItem(ArgumentMatchers.<UpdateItemRequest>any()))
            .thenThrow(ConditionalCheckFailedException.builder().message("stolen").build());
        try {
            client.sendHeartbeat(lockItem);
            fail("expected LockNotGrantedException");
        } catch (LockNotGrantedException expected) {
        }

        assertFalse(monitorThread.isAlive());
        client.close();
    }

    @Test
    public void acquireLock_whenReacquiringSameLock_stopsPreviousSessionMonitorThread() throws Exception {
        setOwnerNameToUuid();
        List<Thread> createdThreads = new ArrayList<>();
        AmazonDynamoDBLockClient client = new AmazonDynamoDBLockClient(
            getLockClientBuilder(recordingThreadCreator(createdThreads)).build());
        when(dynamodb.getItem(ArgumentMatchers.<GetItemRequest>any())).thenReturn(GetItemResponse.builder().build());
        client.acquireLock(sessionMonitorOptions());
        client.acquireLock(sessionMonitorOptions());

        assertEquals(2, createdThreads.size());
        assertFalse("previous acquisition's session monitor should be stopped", createdThreads.get(0).isAlive());
        assertTrue("current acquisition's session monitor should be running", createdThreads.get(1).isAlive());
        client.close();
    }

    private static AcquireLockOptions sessionMonitorOptions() {
        //safe time must be greater than the heartbeat period (3000 ms) and less than the lease duration (10000 ms)
        return AcquireLockOptions.builder(PARTITION_KEY)
            .withSessionMonitor(5000L, Optional.of(() -> {
            }))
            .withTimeUnit(TimeUnit.MILLISECONDS)
            .build();
    }

    @Test
    public void acquireLock_withFencingTokenAttribute_newLockIncrementsTokenInGrantWrite() throws InterruptedException {
        AmazonDynamoDBLockClient client = getFencingLockClient();
        when(dynamodb.getItem(Mockito.<GetItemRequest>any())).thenReturn(GetItemResponse.builder().item(null).build());
        when(dynamodb.updateItem(Mockito.<UpdateItemRequest>any())).thenReturn(fencingTokenResponse("1"));

        LockItem lockItem = client.acquireLock(AcquireLockOptions.builder("asdf").withUpdateExistingLockRecord(true)
            .withDeleteLockOnRelease(false).build());

        assertEquals(Optional.of(1L), lockItem.getFencingToken());
        ArgumentCaptor<UpdateItemRequest> updateItemCaptor = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(dynamodb).updateItem(updateItemCaptor.capture());
        UpdateItemRequest updateItemRequest = updateItemCaptor.getValue();
        assertTrue(updateItemRequest.updateExpression().endsWith(", #fence = if_not_exists(#fence, :fenceZero) + :fenceOne"));
        assertEquals("fence", updateItemRequest.expressionAttributeNames().get("#fence"));
        assertEquals("0", updateItemRequest.expressionAttributeValues().get(":fenceZero").n());
        assertEquals("1", updateItemRequest.expressionAttributeValues().get(":fenceOne").n());
        assertEquals(ReturnValue.UPDATED_NEW, updateItemRequest.returnValues());
    }

    @Test
    public void acquireLock_withFencingTokenAttribute_releasedLockIncrementsTokenBeforeRemovingIsReleased() throws InterruptedException {
        AmazonDynamoDBLockClient client = getFencingLockClient();
        Map<String, AttributeValue> item = new HashMap<>(6);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s("a specific rvn").build());
        item.put("leaseDuration", AttributeValue.builder().s("1").build());
        item.put("isReleased", AttributeValue.builder().bool(true).build());
        item.put("fence", AttributeValue.builder().n("4").build());
        when(dynamodb.getItem(Mockito.<GetItemRequest>any())).thenReturn(GetItemResponse.builder().item(item).build());
        when(dynamodb.updateItem(Mockito.<UpdateItemRequest>any())).thenReturn(fencingTokenResponse("5"));

        LockItem lockItem = client.acquireLock(AcquireLockOptions.builder("asdf").withUpdateExistingLockRecord(true)
            .withDeleteLockOnRelease(false).build());

        assertEquals(Optional.of(5L), lockItem.getFencingToken());
        ArgumentCaptor<UpdateItemRequest> updateItemCaptor = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(dynamodb).updateItem(updateItemCaptor.capture());
        UpdateItemRequest updateItemRequest = updateItemCaptor.getValue();
        assertTrue(updateItemRequest.updateExpression().endsWith(", #fence = if_not_exists(#fence, :fenceZero) + :fenceOne"
            + REMOVE_IS_RELEASED_UPDATE_EXPRESSION));
        assertEquals(ReturnValue.UPDATED_NEW, updateItemRequest.returnValues());
    }

    @Test
    public void acquireLock_withoutFencingTokenAttribute_doesNotRequestOrReturnToken() throws InterruptedException {
        AmazonDynamoDBLockClient client = getLockClient();
        when(dynamodb.getItem(Mockito.<GetItemRequest>any())).thenReturn(GetItemResponse.builder().item(null).build());

        LockItem lockItem = client.acquireLock(AcquireLockOptions.builder("asdf").withUpdateExistingLockRecord(true).build());

        assertEquals(Optional.empty(), lockItem.getFencingToken());
        ArgumentCaptor<UpdateItemRequest> updateItemCaptor = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(dynamodb).updateItem(updateItemCaptor.capture());
        UpdateItemRequest updateItemRequest = updateItemCaptor.getValue();
        assertFalse(updateItemRequest.updateExpression().contains("#fence"));
        assertEquals(null, updateItemRequest.returnValues());
    }

    @Test
    public void getLock_withFencingTokenAttribute_readsTokenAndOmitsItFromAdditionalAttributes() {
        AmazonDynamoDBLockClient client = getFencingLockClient();
        Map<String, AttributeValue> item = new HashMap<>(5);
        item.put("customer", AttributeValue.builder().s("customer1").build());
        item.put("ownerName", AttributeValue.builder().s("foobar").build());
        item.put("recordVersionNumber", AttributeValue.builder().s("a specific rvn").build());
        item.put("leaseDuration", AttributeValue.builder().s("1").build());
        item.put("fence", AttributeValue.builder().n("42").build());
        when(dynamodb.getItem(Mockito.<GetItemRequest>any())).thenReturn(GetItemResponse.builder().item(item).build());

        LockItem lockItem = client.getLockFromDynamoDB(GetLockOptions.builder("customer1").build()).get();

        assertEquals(Optional.of(42L), lockItem.getFencingToken());
        assertFalse(lockItem.getAdditionalAttributes().containsKey("fence"));
    }

    private static UpdateItemResponse fencingTokenResponse(final String token) {
        Map<String, AttributeValue> attributes = new HashMap<>(1);
        attributes.put("fence", AttributeValue.builder().n(token).build());
        return UpdateItemResponse.builder().attributes(attributes).build();
    }

    private AmazonDynamoDBLockClient getFencingLockClient() {
        return spy(new AmazonDynamoDBLockClient(
            getLockClientBuilder(null)
                .withFencingTokenAttribute("fence")
                .build()));
    }

    private static Function<String, ThreadFactory> recordingThreadCreator(final List<Thread> createdThreads) {
        return threadName -> runnable -> {
            final Thread thread = new Thread(runnable, threadName);
            createdThreads.add(thread);
            return thread;
        };
    }

    private AmazonDynamoDBLockClient getLockClient() {
        return spy(new AmazonDynamoDBLockClient(
            getLockClientBuilder(null)
                .build()));
    }

    private AmazonDynamoDBLockClient getLockClientWithSortKey() {
        return spy(new AmazonDynamoDBLockClient(
            getLockClientBuilder(null)
                .withSortKeyName("sort")
                .build()));
    }

    private AmazonDynamoDBLockClientOptions.AmazonDynamoDBLockClientOptionsBuilder getLockClientBuilder(Function<String, ThreadFactory> threadFactoryFunction) {
        return new AmazonDynamoDBLockClientOptions.AmazonDynamoDBLockClientOptionsBuilder(
            dynamodb, "locks", null, threadFactoryFunction)
            .withHeartbeatPeriod(3000L)
            .withLeaseDuration(10000L)
            .withTimeUnit(TimeUnit.MILLISECONDS)
            .withPartitionKeyName("customer")
            .withCreateHeartbeatBackgroundThread(false);
    }

    /**
     * Requires power mockito to mock the system and static calls.
     * @return
     */
    public static UUID setOwnerNameToUuid() {
        final UUID uuid = UUID.randomUUID(); //get UUID for use in test
        PowerMockito.mockStatic(UUID.class); //, invocation -> uuid); //mock UUID
        when(UUID.randomUUID()).thenReturn(uuid); //return pregenerated uuid
        PowerMockito.mockStatic(Inet4Address.class);
        try {
            when(Inet4Address.getLocalHost()).thenThrow(new UnknownHostException());
        } catch(UnknownHostException willNotHappenBecauseItsMocked) {
            throw new Error("mock not configured correctly");
        }
        return uuid;
    }
}
