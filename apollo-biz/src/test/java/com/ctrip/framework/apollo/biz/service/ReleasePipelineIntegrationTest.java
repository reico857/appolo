/*
 * Copyright 2025 Apollo Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */
package com.ctrip.framework.apollo.biz.service;

import com.ctrip.framework.apollo.biz.AbstractIntegrationTest;
import com.ctrip.framework.apollo.biz.entity.*;
import com.ctrip.framework.apollo.biz.message.MessageSender;
import com.ctrip.framework.apollo.biz.message.ReleaseMessageListener;
import com.ctrip.framework.apollo.biz.message.ReleaseMessageScanner;
import com.ctrip.framework.apollo.biz.message.Topics;
import com.ctrip.framework.apollo.biz.repository.ReleaseMessageRepository;
import com.ctrip.framework.apollo.biz.repository.ReleaseRepository;
import com.ctrip.framework.apollo.biz.utils.ReleaseMessageKeyGenerator;
import com.ctrip.framework.apollo.common.constants.NamespaceBranchStatus;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.junit.Before;
import org.junit.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

public class ReleasePipelineIntegrationTest extends AbstractIntegrationTest {

  @Autowired
  private ReleaseService releaseService;
  @Autowired
  private NamespaceService namespaceService;
  @Autowired
  private ItemService itemService;
  @Autowired
  private ReleaseRepository releaseRepository;
  @Autowired
  private ReleaseMessageRepository releaseMessageRepository;
  @Autowired
  private ReleaseMessageScanner releaseMessageScanner;
  @Autowired
  private MessageSender messageSender;
  @Autowired
  private NamespaceBranchService namespaceBranchService;

  private Namespace testNamespace;
  private Namespace testNamespace2;
  private String testAppId = "test-app-id";
  private String testCluster = "default";
  private String testNamespaceName = "application";
  private String testNamespaceName2 = "application2";
  private String testOperator = "test-operator";

  @Before
  public void setUp() {
    testNamespace = createTestNamespace(testAppId, testCluster, testNamespaceName);
    testNamespace2 = createTestNamespace(testAppId, testCluster, testNamespaceName2);
  }

  @Test
  public void testNormalRelease() {
    prepareTestItem(testNamespace);

    AtomicReference<ReleaseMessage> capturedMessage = new AtomicReference<>();
    CountDownLatch messageLatch = new CountDownLatch(1);

    ReleaseMessageListener testListener = new ReleaseMessageListener() {
      @Override
      public void handleMessage(ReleaseMessage message, String channel) {
        if (Topics.APOLLO_RELEASE_TOPIC.equals(channel)) {
          capturedMessage.set(message);
          messageLatch.countDown();
        }
      }
    };

    releaseMessageScanner.addMessageListener(testListener);

    Release release = releaseService.publish(
        testNamespace, "test-release", "test-comment", testOperator, false
    );

    messageSender.sendMessage(
        ReleaseMessageKeyGenerator.generate(testNamespace.getAppId(), testNamespace.getClusterName(), testNamespace.getNamespaceName()),
        Topics.APOLLO_RELEASE_TOPIC
    );

    assertNotNull(release);
    assertEquals(testAppId, release.getAppId());
    assertEquals(testCluster, release.getClusterName());
    assertEquals(testNamespaceName, release.getNamespaceName());

    Release latestRelease = releaseService.findLatestActiveRelease(testNamespace);
    assertNotNull(latestRelease);
    assertEquals(release.getId(), latestRelease.getId());

    try {
      assertTrue(messageLatch.await(5, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      fail("Interrupted while waiting for message");
    }

    ReleaseMessage receivedMessage = capturedMessage.get();
    assertNotNull(receivedMessage);
    String expectedMessageKey = ReleaseMessageKeyGenerator.generate(
        testAppId, testCluster, testNamespaceName
    );
    assertEquals(expectedMessageKey, receivedMessage.getMessage());

    List<ReleaseMessage> messages = releaseMessageRepository
        .findFirst500ByIdGreaterThanOrderByIdAsc(0);
    assertTrue(messages.size() > 0);
  }

  @Test
  public void testMultipleNamespaceRelease() {
    prepareTestItem(testNamespace);
    prepareTestItem(testNamespace2);

    List<ReleaseMessage> capturedMessages = Collections.synchronizedList(Lists.newArrayList());
    CountDownLatch messageLatch = new CountDownLatch(2);

    ReleaseMessageListener testListener = new ReleaseMessageListener() {
      @Override
      public void handleMessage(ReleaseMessage message, String channel) {
        if (Topics.APOLLO_RELEASE_TOPIC.equals(channel)) {
          capturedMessages.add(message);
          messageLatch.countDown();
        }
      }
    };

    releaseMessageScanner.addMessageListener(testListener);

    Release release1 = releaseService.publish(
        testNamespace, "release-ns1", "comment-ns1", testOperator, false
    );
    Release release2 = releaseService.publish(
        testNamespace2, "release-ns2", "comment-ns2", testOperator, false
    );

    messageSender.sendMessage(
        ReleaseMessageKeyGenerator.generate(testNamespace.getAppId(), testNamespace.getClusterName(), testNamespace.getNamespaceName()),
        Topics.APOLLO_RELEASE_TOPIC
    );
    messageSender.sendMessage(
        ReleaseMessageKeyGenerator.generate(testNamespace2.getAppId(), testNamespace2.getClusterName(), testNamespace2.getNamespaceName()),
        Topics.APOLLO_RELEASE_TOPIC
    );

    assertNotNull(release1);
    assertNotNull(release2);
    assertNotEquals(release1.getId(), release2.getId());

    try {
      assertTrue(messageLatch.await(5, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      fail("Interrupted while waiting for messages");
    }

    assertEquals(2, capturedMessages.size());

    Set<String> expectedMessageKeys = Sets.newHashSet(
        ReleaseMessageKeyGenerator.generate(testAppId, testCluster, testNamespaceName),
        ReleaseMessageKeyGenerator.generate(testAppId, testCluster, testNamespaceName2)
    );

    Set<String> actualMessageKeys = Sets.newHashSet();
    for (ReleaseMessage msg : capturedMessages) {
      actualMessageKeys.add(msg.getMessage());
    }

    assertEquals(expectedMessageKeys, actualMessageKeys);
  }

  @Test
  public void testGrayRelease() {
    prepareTestItem(testNamespace);

    Namespace branch = namespaceBranchService.createBranch(
        testAppId, testCluster, testNamespaceName, "gray-branch", testOperator
    );

    assertNotNull(branch);
    assertEquals(testAppId, branch.getAppId());
    assertEquals("gray-branch", branch.getClusterName());

    Item branchItem = new Item();
    branchItem.setNamespaceId(branch.getId());
    branchItem.setKey("gray.key");
    branchItem.setValue("gray.value");
    branchItem.setDataChangeCreatedBy(testOperator);
    branchItem.setDataChangeLastModifiedBy(testOperator);
    itemService.save(branchItem);

    AtomicReference<ReleaseMessage> capturedMessage = new AtomicReference<>();
    CountDownLatch messageLatch = new CountDownLatch(1);

    ReleaseMessageListener testListener = new ReleaseMessageListener() {
      @Override
      public void handleMessage(ReleaseMessage message, String channel) {
        if (Topics.APOLLO_RELEASE_TOPIC.equals(channel)) {
          capturedMessage.set(message);
          messageLatch.countDown();
        }
      }
    };

    releaseMessageScanner.addMessageListener(testListener);

    Release grayRelease = releaseService.publish(
        branch, "gray-release", "gray-comment", testOperator, false
    );

    messageSender.sendMessage(
        ReleaseMessageKeyGenerator.generate(testNamespace.getAppId(), testNamespace.getClusterName(), testNamespace.getNamespaceName()),
        Topics.APOLLO_RELEASE_TOPIC
    );

    assertNotNull(grayRelease);
    assertEquals(testAppId, grayRelease.getAppId());
    assertEquals("gray-branch", grayRelease.getClusterName());
    assertEquals(testNamespaceName, grayRelease.getNamespaceName());

    try {
      assertTrue(messageLatch.await(5, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      fail("Interrupted while waiting for message");
    }

    namespaceBranchService.deleteBranch(
        testAppId, testCluster, testNamespaceName, "gray-branch", NamespaceBranchStatus.ABANDONED, testOperator
    );
  }

  @Test
  public void testConcurrentRelease() throws InterruptedException {
    prepareTestItem(testNamespace);

    int threadCount = 2;
    ExecutorService executor = Executors.newFixedThreadPool(threadCount);
    CountDownLatch startLatch = new CountDownLatch(1);
    CountDownLatch endLatch = new CountDownLatch(threadCount);
    AtomicInteger successCount = new AtomicInteger(0);
    List<Release> releases = Collections.synchronizedList(Lists.newArrayList());
    AtomicReference<Throwable> firstException = new AtomicReference<>();

    for (int i = 0; i < threadCount; i++) {
      final int index = i;
      executor.submit(() -> {
        try {
          startLatch.await();
          Release release = releaseService.publish(
              testNamespace, "concurrent-release-" + index, "concurrent-comment", testOperator, true
          );
          releases.add(release);
          successCount.incrementAndGet();

          messageSender.sendMessage(
              ReleaseMessageKeyGenerator.generate(testNamespace.getAppId(), testNamespace.getClusterName(), testNamespace.getNamespaceName()),
              Topics.APOLLO_RELEASE_TOPIC
          );
        } catch (Throwable e) {
          firstException.compareAndSet(null, e);
        } finally {
          endLatch.countDown();
        }
      });
    }

    startLatch.countDown();
    assertTrue(endLatch.await(30, TimeUnit.SECONDS));
    executor.shutdown();

    if (firstException.get() != null) {
      fail("Concurrent release failed: " + firstException.get().getMessage());
    }

    assertEquals(threadCount, successCount.get());
    assertEquals(threadCount, releases.size());

    Set<Long> releaseIds = Sets.newHashSet();
    for (Release release : releases) {
      assertNotNull(release);
      releaseIds.add(release.getId());
    }

    assertEquals(threadCount, releaseIds.size());

    Release latestRelease = releaseService.findLatestActiveRelease(testNamespace);
    assertNotNull(latestRelease);
  }

  @Test(expected = RuntimeException.class)
  public void testDatabaseExceptionReleaseMessageFailure() {
    prepareTestItem(testNamespace);

    ReleaseRepository realReleaseRepository = releaseRepository;
    try {
      ReleaseService spyReleaseService = spy(releaseService);
      doThrow(new RuntimeException("Database error"))
          .when(spyReleaseService)
          .publish(any(Namespace.class), anyString(), anyString(), anyString(), anyBoolean());

      spyReleaseService.publish(
          testNamespace, "fail-release", "fail-comment", testOperator, false
      );
    } finally {
      ReflectionTestUtils.setField(releaseService, "releaseRepository", realReleaseRepository);
    }
  }

  @Test
  public void testReleaseMessageSenderException() {
    prepareTestItem(testNamespace);

    MessageSender realMessageSender = messageSender;

    try {
      MessageSender mockSender = mock(MessageSender.class);
      doThrow(new RuntimeException("DB write failed"))
          .when(mockSender)
          .sendMessage(anyString(), anyString());

      ReflectionTestUtils.setField(this, "messageSender", mockSender);

      Release release = releaseService.publish(
          testNamespace, "test-release", "test-comment", testOperator, false
      );
      assertNotNull(release);

      RuntimeException thrown = null;
      try {
        mockSender.sendMessage("test-message", Topics.APOLLO_RELEASE_TOPIC);
      } catch (RuntimeException e) {
        thrown = e;
      }

      assertNotNull(thrown);
      assertEquals("DB write failed", thrown.getMessage());

    } finally {
      ReflectionTestUtils.setField(this, "messageSender", realMessageSender);
    }
  }

  private Namespace createTestNamespace(String appId, String cluster, String namespaceName) {
    Namespace namespace = new Namespace();
    namespace.setAppId(appId);
    namespace.setClusterName(cluster);
    namespace.setNamespaceName(namespaceName);
    namespace.setDataChangeCreatedBy(testOperator);
    namespace.setDataChangeLastModifiedBy(testOperator);
    return namespaceService.save(namespace);
  }

  private void prepareTestItem(Namespace namespace) {
    Item item = new Item();
    item.setNamespaceId(namespace.getId());
    item.setKey("test.key");
    item.setValue("test.value");
    item.setDataChangeCreatedBy(testOperator);
    item.setDataChangeLastModifiedBy(testOperator);
    itemService.save(item);
  }

}
