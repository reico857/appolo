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
package com.ctrip.framework.apollo.integration.release;

import com.ctrip.framework.apollo.biz.entity.Namespace;
import com.ctrip.framework.apollo.biz.entity.Release;
import com.ctrip.framework.apollo.biz.entity.ReleaseMessage;
import com.ctrip.framework.apollo.biz.message.MessageSender;
import com.ctrip.framework.apollo.biz.message.Topics;
import com.ctrip.framework.apollo.biz.repository.ReleaseMessageRepository;
import com.ctrip.framework.apollo.biz.repository.ReleaseRepository;
import com.ctrip.framework.apollo.biz.service.NamespaceService;
import com.ctrip.framework.apollo.biz.service.ReleaseService;
import com.ctrip.framework.apollo.biz.utils.ReleaseMessageKeyGenerator;
import com.ctrip.framework.apollo.common.dto.ReleaseDTO;
import com.ctrip.framework.apollo.configservice.controller.NotificationControllerV2;
import com.ctrip.framework.apollo.configservice.service.ReleaseMessageServiceWithCache;
import com.ctrip.framework.apollo.core.ConfigConsts;
import com.ctrip.framework.apollo.core.dto.ApolloConfigNotification;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.context.request.async.DeferredResult;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/**
 * Integration test suite for Apollo configuration release workflow.
 * Covers: AdminService release, ConfigService ReleaseMessage handling, and client long polling notification.
 */
@RunWith(MockitoJUnitRunner.class)
public class ReleaseIntegrationTest {

  private static final String APP_ID = "testAppId";
  private static final String CLUSTER_NAME = "default";
  private static final String NAMESPACE_APPLICATION = "application";
  private static final String NAMESPACE_PUBLIC = "public-namespace";
  private static final String RELEASE_NAME = "release-v1";
  private static final String RELEASE_COMMENT = "test release";
  private static final String OPERATOR = "test-operator";

  @Mock
  private ReleaseService releaseService;

  @Mock
  private NamespaceService namespaceService;

  @Mock
  private MessageSender messageSender;

  @Mock
  private ReleaseMessageRepository releaseMessageRepository;

  @Mock
  private ReleaseMessageServiceWithCache releaseMessageServiceWithCache;

  private ReleaseMessageServiceWithCache realReleaseMessageCache;

  @Before
  public void setUp() {
    realReleaseMessageCache = new ReleaseMessageServiceWithCache(
        releaseMessageRepository, mock(com.ctrip.framework.apollo.biz.config.BizConfig.class));
  }

  // ==================== Normal Release Test ====================

  @Test
  public void testNormalReleaseFlow() throws Exception {
    String expectedMessage = ReleaseMessageKeyGenerator.generate(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION);

    Namespace mockNamespace = createMockNamespace(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION);
    Release mockRelease = createMockRelease(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION);

    when(namespaceService.findOne(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION)).thenReturn(mockNamespace);
    when(releaseService.publish(any(Namespace.class), eq(RELEASE_NAME), eq(RELEASE_COMMENT),
        eq(OPERATOR), eq(false))).thenReturn(mockRelease);

    com.ctrip.framework.apollo.adminservice.controller.ReleaseController releaseController =
        new com.ctrip.framework.apollo.adminservice.controller.ReleaseController(
            releaseService, namespaceService, messageSender, null);

    ReleaseDTO result = releaseController.publish(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION,
        RELEASE_NAME, RELEASE_COMMENT, OPERATOR, false);

    assertThat(result).isNotNull();
    assertThat(result.getName()).isEqualTo(RELEASE_NAME);
    assertThat(result.getAppId()).isEqualTo(APP_ID);
    assertThat(result.getNamespaceName()).isEqualTo(NAMESPACE_APPLICATION);

    ArgumentCaptor<String> messageCaptor = ArgumentCaptor.forClass(String.class);
    verify(messageSender, times(1)).sendMessage(messageCaptor.capture(), eq(Topics.APOLLO_RELEASE_TOPIC));
    assertThat(messageCaptor.getValue()).isEqualTo(expectedMessage);
  }

  // ==================== Multi-Namespace Release Test ====================

  @Test
  public void testMultiNamespaceReleaseFlow() throws Exception {
    String namespace1 = NAMESPACE_APPLICATION;
    String namespace2 = "database";
    String namespace3 = "redis";

    String message1 = ReleaseMessageKeyGenerator.generate(APP_ID, CLUSTER_NAME, namespace1);
    String message2 = ReleaseMessageKeyGenerator.generate(APP_ID, CLUSTER_NAME, namespace2);
    String message3 = ReleaseMessageKeyGenerator.generate(APP_ID, CLUSTER_NAME, namespace3);

    when(namespaceService.findOne(APP_ID, CLUSTER_NAME, namespace1))
        .thenReturn(createMockNamespace(APP_ID, CLUSTER_NAME, namespace1));
    when(namespaceService.findOne(APP_ID, CLUSTER_NAME, namespace2))
        .thenReturn(createMockNamespace(APP_ID, CLUSTER_NAME, namespace2));
    when(namespaceService.findOne(APP_ID, CLUSTER_NAME, namespace3))
        .thenReturn(createMockNamespace(APP_ID, CLUSTER_NAME, namespace3));

    when(releaseService.publish(any(Namespace.class), eq(RELEASE_NAME), eq(RELEASE_COMMENT),
        eq(OPERATOR), eq(false)))
        .thenReturn(createMockRelease(APP_ID, CLUSTER_NAME, namespace1))
        .thenReturn(createMockRelease(APP_ID, CLUSTER_NAME, namespace2))
        .thenReturn(createMockRelease(APP_ID, CLUSTER_NAME, namespace3));

    com.ctrip.framework.apollo.adminservice.controller.ReleaseController releaseController =
        new com.ctrip.framework.apollo.adminservice.controller.ReleaseController(
            releaseService, namespaceService, messageSender, null);

    releaseController.publish(APP_ID, CLUSTER_NAME, namespace1, RELEASE_NAME, RELEASE_COMMENT, OPERATOR, false);
    releaseController.publish(APP_ID, CLUSTER_NAME, namespace2, RELEASE_NAME, RELEASE_COMMENT, OPERATOR, false);
    releaseController.publish(APP_ID, CLUSTER_NAME, namespace3, RELEASE_NAME, RELEASE_COMMENT, OPERATOR, false);

    ArgumentCaptor<String> messageCaptor = ArgumentCaptor.forClass(String.class);
    verify(messageSender, times(3)).sendMessage(messageCaptor.capture(), eq(Topics.APOLLO_RELEASE_TOPIC));

    List<String> capturedMessages = messageCaptor.getAllValues();
    assertThat(capturedMessages).containsExactly(message1, message2, message3);
  }

  // ==================== Gray Release Test ====================

  @Test
  public void testGrayReleaseFlow() throws Exception {
    String branchName = "gray-branch";
    String grayMessage = ReleaseMessageKeyGenerator.generate(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION);

    Namespace mockNamespace = createMockNamespace(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION);
    Release mockGrayRelease = createMockRelease(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION);

    when(namespaceService.findOne(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION)).thenReturn(mockNamespace);
    when(releaseService.mergeBranchChangeSetsAndRelease(any(Namespace.class), eq(branchName),
        eq(RELEASE_NAME), eq(RELEASE_COMMENT), eq(false), any())).thenReturn(mockGrayRelease);

    com.ctrip.framework.apollo.adminservice.controller.ReleaseController releaseController =
        new com.ctrip.framework.apollo.adminservice.controller.ReleaseController(
            releaseService, namespaceService, messageSender, mock(com.ctrip.framework.apollo.biz.service.NamespaceBranchService.class));

    ReleaseDTO result = releaseController.updateAndPublish(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION,
        RELEASE_NAME, branchName, true, RELEASE_COMMENT, false, mock(com.ctrip.framework.apollo.common.dto.ItemChangeSets.class));

    assertThat(result).isNotNull();
    assertThat(result.getName()).isEqualTo(RELEASE_NAME);

    ArgumentCaptor<String> messageCaptor = ArgumentCaptor.forClass(String.class);
    verify(messageSender, times(1)).sendMessage(messageCaptor.capture(), eq(Topics.APOLLO_RELEASE_TOPIC));
    assertThat(messageCaptor.getValue()).isEqualTo(grayMessage);
  }

  @Test
  public void testGrayReleaseWithParentNamespace() throws Exception {
    String parentCluster = "parent-cluster";
    String expectedMessage = ReleaseMessageKeyGenerator.generate(APP_ID, parentCluster, NAMESPACE_APPLICATION);

    Namespace mockChildNamespace = createMockNamespace(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION);
    Namespace mockParentNamespace = createMockNamespace(APP_ID, parentCluster, NAMESPACE_APPLICATION);
    Release mockRelease = createMockRelease(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION);

    when(namespaceService.findOne(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION)).thenReturn(mockChildNamespace);
    when(releaseService.publish(any(Namespace.class), eq(RELEASE_NAME), eq(RELEASE_COMMENT),
        eq(OPERATOR), eq(false))).thenReturn(mockRelease);
    when(namespaceService.findParentNamespace(mockChildNamespace)).thenReturn(mockParentNamespace);

    com.ctrip.framework.apollo.adminservice.controller.ReleaseController releaseController =
        new com.ctrip.framework.apollo.adminservice.controller.ReleaseController(
            releaseService, namespaceService, messageSender, null);

    releaseController.publish(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION,
        RELEASE_NAME, RELEASE_COMMENT, OPERATOR, false);

    ArgumentCaptor<String> messageCaptor = ArgumentCaptor.forClass(String.class);
    verify(messageSender, times(1)).sendMessage(messageCaptor.capture(), eq(Topics.APOLLO_RELEASE_TOPIC));
    assertThat(messageCaptor.getValue()).isEqualTo(expectedMessage);
  }

  // ==================== Concurrent Release Test ====================

  @Test
  public void testConcurrentReleaseFlow() throws Exception {
    int concurrentThreads = 2;
    ExecutorService executor = Executors.newFixedThreadPool(concurrentThreads);
    CountDownLatch startLatch = new CountDownLatch(1);
    CountDownLatch completeLatch = new CountDownLatch(concurrentThreads);

    String namespace1 = NAMESPACE_APPLICATION;
    String namespace2 = "concurrent-namespace";
    String message1 = ReleaseMessageKeyGenerator.generate(APP_ID, CLUSTER_NAME, namespace1);
    String message2 = ReleaseMessageKeyGenerator.generate(APP_ID, CLUSTER_NAME, namespace2);

    when(namespaceService.findOne(APP_ID, CLUSTER_NAME, namespace1))
        .thenReturn(createMockNamespace(APP_ID, CLUSTER_NAME, namespace1));
    when(namespaceService.findOne(APP_ID, CLUSTER_NAME, namespace2))
        .thenReturn(createMockNamespace(APP_ID, CLUSTER_NAME, namespace2));

    when(releaseService.publish(any(Namespace.class), eq(RELEASE_NAME), eq(RELEASE_COMMENT),
        eq(OPERATOR), eq(false)))
        .thenReturn(createMockRelease(APP_ID, CLUSTER_NAME, namespace1))
        .thenReturn(createMockRelease(APP_ID, CLUSTER_NAME, namespace2));

    com.ctrip.framework.apollo.adminservice.controller.ReleaseController releaseController =
        new com.ctrip.framework.apollo.adminservice.controller.ReleaseController(
            releaseService, namespaceService, messageSender, null);

    AtomicReference<ReleaseDTO> result1 = new AtomicReference<>();
    AtomicReference<ReleaseDTO> result2 = new AtomicReference<>();

    executor.submit(() -> {
      try {
        startLatch.await();
        result1.set(releaseController.publish(APP_ID, CLUSTER_NAME, namespace1,
            RELEASE_NAME, RELEASE_COMMENT, OPERATOR, false));
      } catch (Exception e) {
        throw new RuntimeException(e);
      } finally {
        completeLatch.countDown();
      }
    });

    executor.submit(() -> {
      try {
        startLatch.await();
        result2.set(releaseController.publish(APP_ID, CLUSTER_NAME, namespace2,
            RELEASE_NAME, RELEASE_COMMENT, OPERATOR, false));
      } catch (Exception e) {
        throw new RuntimeException(e);
      } finally {
        completeLatch.countDown();
      }
    });

    startLatch.countDown();
    boolean completed = completeLatch.await(10, TimeUnit.SECONDS);
    assertThat(completed).isTrue();

    assertThat(result1.get()).isNotNull();
    assertThat(result2.get()).isNotNull();

    ArgumentCaptor<String> messageCaptor = ArgumentCaptor.forClass(String.class);
    verify(messageSender, times(2)).sendMessage(messageCaptor.capture(), eq(Topics.APOLLO_RELEASE_TOPIC));

    List<String> capturedMessages = messageCaptor.getAllValues();
    assertThat(capturedMessages).containsExactlyInAnyOrder(message1, message2);

    executor.shutdown();
  }

  // ==================== Database Exception Test ====================

  @Test(expected = RuntimeException.class)
  public void testReleaseMessageDatabaseWriteFailure() throws Exception {
    Namespace mockNamespace = createMockNamespace(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION);
    Release mockRelease = createMockRelease(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION);

    when(namespaceService.findOne(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION)).thenReturn(mockNamespace);
    when(releaseService.publish(any(Namespace.class), eq(RELEASE_NAME), eq(RELEASE_COMMENT),
        eq(OPERATOR), eq(false))).thenReturn(mockRelease);
    when(messageSender.sendMessage(anyString(), eq(Topics.APOLLO_RELEASE_TOPIC)))
        .thenThrow(new RuntimeException("Database connection timeout"));

    com.ctrip.framework.apollo.adminservice.controller.ReleaseController releaseController =
        new com.ctrip.framework.apollo.adminservice.controller.ReleaseController(
            releaseService, namespaceService, messageSender, null);

    try {
      releaseController.publish(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION,
          RELEASE_NAME, RELEASE_COMMENT, OPERATOR, false);
    } finally {
      verify(messageSender, times(1)).sendMessage(anyString(), eq(Topics.APOLLO_RELEASE_TOPIC));
    }
  }

  @Test
  public void testReleaseMessageCacheUpdateAfterFailure() throws Exception {
    String message = ReleaseMessageKeyGenerator.generate(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION);

    when(releaseMessageRepository.save(any(ReleaseMessage.class)))
        .thenThrow(new RuntimeException("Database unavailable"));

    com.ctrip.framework.apollo.biz.message.DatabaseMessageSender messageSender =
        new com.ctrip.framework.apollo.biz.message.DatabaseMessageSender(releaseMessageRepository);

    try {
      messageSender.sendMessage(message, Topics.APOLLO_RELEASE_TOPIC);
    } catch (RuntimeException e) {
      assertThat(e.getMessage()).contains("Database unavailable");
    }

    verify(releaseMessageRepository, times(1)).save(any(ReleaseMessage.class));
  }

  // ==================== Client Long Polling Notification Test ====================

  @Test
  public void testClientLongPollingNotification() throws Exception {
    String watchKey = ReleaseMessageKeyGenerator.generate(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION);
    long clientNotificationId = 1;
    long newReleaseMessageId = 100;

    com.ctrip.framework.apollo.configservice.util.WatchKeysUtil watchKeysUtil = mock(
        com.ctrip.framework.apollo.configservice.util.WatchKeysUtil.class);
    com.ctrip.framework.apollo.biz.utils.EntityManagerUtil entityManagerUtil = mock(
        com.ctrip.framework.apollo.biz.utils.EntityManagerUtil.class);
    com.ctrip.framework.apollo.configservice.util.NamespaceUtil namespaceUtil = mock(
        com.ctrip.framework.apollo.configservice.util.NamespaceUtil.class);
    com.ctrip.framework.apollo.biz.config.BizConfig bizConfig = mock(
        com.ctrip.framework.apollo.biz.config.BizConfig.class);

    when(bizConfig.longPollingTimeoutInMilli()).thenReturn(60000L);
    when(bizConfig.releaseMessageNotificationBatch()).thenReturn(100);
    when(bizConfig.releaseMessageNotificationBatchIntervalInMilli()).thenReturn(5);
    when(namespaceUtil.filterNamespaceName(NAMESPACE_APPLICATION)).thenReturn(NAMESPACE_APPLICATION);
    when(namespaceUtil.normalizeNamespace(APP_ID, NAMESPACE_APPLICATION)).thenReturn(NAMESPACE_APPLICATION);

    com.google.common.collect.Multimap<String, String> watchKeysMap = com.google.common.collect.HashMultimap.create();
    watchKeysMap.put(NAMESPACE_APPLICATION, watchKey);
    when(watchKeysUtil.assembleAllWatchKeys(eq(APP_ID), eq(CLUSTER_NAME), any(), any()))
        .thenReturn(watchKeysMap);
    when(releaseMessageServiceWithCache.findLatestReleaseMessagesGroupByMessages(any()))
        .thenReturn(java.util.Collections.emptyList());

    NotificationControllerV2 notificationController = new NotificationControllerV2(
        watchKeysUtil, releaseMessageServiceWithCache, entityManagerUtil, namespaceUtil,
        new com.google.gson.Gson(), bizConfig);

    String notificationsJson = String.format(
        "[{\"namespaceName\":\"%s\",\"notificationId\":%d}]", NAMESPACE_APPLICATION, clientNotificationId);

    DeferredResult<ResponseEntity<List<ApolloConfigNotification>>> deferredResult =
        notificationController.pollNotification(APP_ID, CLUSTER_NAME, notificationsJson, null, "127.0.0.1");

    assertThat(deferredResult).isNotNull();
    assertThat(deferredResult.hasResult()).isFalse();

    ReleaseMessage releaseMessage = new ReleaseMessage(watchKey);
    releaseMessage.setId(newReleaseMessageId);

    notificationController.handleMessage(releaseMessage, Topics.APOLLO_RELEASE_TOPIC);

    await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
      assertThat(deferredResult.hasResult()).isTrue();
      ResponseEntity<List<ApolloConfigNotification>> response =
          (ResponseEntity<List<ApolloConfigNotification>>) deferredResult.getResult();

      assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
      assertThat(response.getBody()).hasSize(1);

      ApolloConfigNotification notification = response.getBody().get(0);
      assertThat(notification.getNamespaceName()).isEqualTo(NAMESPACE_APPLICATION);
      assertThat(notification.getNotificationId()).isEqualTo(newReleaseMessageId);
      assertThat(notification.getMessages()).containsEntry(watchKey, newReleaseMessageId);
    });
  }

  @Test
  public void testClientLongPollingTimeout() throws Exception {
    String watchKey = ReleaseMessageKeyGenerator.generate(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION);
    long clientNotificationId = 1;

    com.ctrip.framework.apollo.configservice.util.WatchKeysUtil watchKeysUtil = mock(
        com.ctrip.framework.apollo.configservice.util.WatchKeysUtil.class);
    com.ctrip.framework.apollo.biz.utils.EntityManagerUtil entityManagerUtil = mock(
        com.ctrip.framework.apollo.biz.utils.EntityManagerUtil.class);
    com.ctrip.framework.apollo.configservice.util.NamespaceUtil namespaceUtil = mock(
        com.ctrip.framework.apollo.configservice.util.NamespaceUtil.class);
    com.ctrip.framework.apollo.biz.config.BizConfig bizConfig = mock(
        com.ctrip.framework.apollo.biz.config.BizConfig.class);

    when(bizConfig.longPollingTimeoutInMilli()).thenReturn(100L);
    when(bizConfig.releaseMessageNotificationBatch()).thenReturn(100);
    when(bizConfig.releaseMessageNotificationBatchIntervalInMilli()).thenReturn(5);
    when(namespaceUtil.filterNamespaceName(NAMESPACE_APPLICATION)).thenReturn(NAMESPACE_APPLICATION);
    when(namespaceUtil.normalizeNamespace(APP_ID, NAMESPACE_APPLICATION)).thenReturn(NAMESPACE_APPLICATION);

    com.google.common.collect.Multimap<String, String> watchKeysMap = com.google.common.collect.HashMultimap.create();
    watchKeysMap.put(NAMESPACE_APPLICATION, watchKey);
    when(watchKeysUtil.assembleAllWatchKeys(eq(APP_ID), eq(CLUSTER_NAME), any(), any()))
        .thenReturn(watchKeysMap);
    when(releaseMessageServiceWithCache.findLatestReleaseMessagesGroupByMessages(any()))
        .thenReturn(java.util.Collections.emptyList());

    NotificationControllerV2 notificationController = new NotificationControllerV2(
        watchKeysUtil, releaseMessageServiceWithCache, entityManagerUtil, namespaceUtil,
        new com.google.gson.Gson(), bizConfig);

    String notificationsJson = String.format(
        "[{\"namespaceName\":\"%s\",\"notificationId\":%d}]", NAMESPACE_APPLICATION, clientNotificationId);

    DeferredResult<ResponseEntity<List<ApolloConfigNotification>>> deferredResult =
        notificationController.pollNotification(APP_ID, CLUSTER_NAME, notificationsJson, null, "127.0.0.1");

    await().atMost(500, TimeUnit.MILLISECONDS).untilAsserted(() -> {
      assertThat(deferredResult.hasResult()).isTrue();
      ResponseEntity<List<ApolloConfigNotification>> response =
          (ResponseEntity<List<ApolloConfigNotification>>) deferredResult.getResult();
      assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_MODIFIED);
    });
  }

  @Test
  public void testMultipleClientsReceiveNotification() throws Exception {
    String watchKey = ReleaseMessageKeyGenerator.generate(APP_ID, CLUSTER_NAME, NAMESPACE_APPLICATION);
    long clientNotificationId = 1;
    long newReleaseMessageId = 200;

    com.ctrip.framework.apollo.configservice.util.WatchKeysUtil watchKeysUtil = mock(
        com.ctrip.framework.apollo.configservice.util.WatchKeysUtil.class);
    com.ctrip.framework.apollo.biz.utils.EntityManagerUtil entityManagerUtil = mock(
        com.ctrip.framework.apollo.biz.utils.EntityManagerUtil.class);
    com.ctrip.framework.apollo.configservice.util.NamespaceUtil namespaceUtil = mock(
        com.ctrip.framework.apollo.configservice.util.NamespaceUtil.class);
    com.ctrip.framework.apollo.biz.config.BizConfig bizConfig = mock(
        com.ctrip.framework.apollo.biz.config.BizConfig.class);

    when(bizConfig.longPollingTimeoutInMilli()).thenReturn(60000L);
    when(bizConfig.releaseMessageNotificationBatch()).thenReturn(100);
    when(bizConfig.releaseMessageNotificationBatchIntervalInMilli()).thenReturn(5);
    when(namespaceUtil.filterNamespaceName(NAMESPACE_APPLICATION)).thenReturn(NAMESPACE_APPLICATION);
    when(namespaceUtil.normalizeNamespace(APP_ID, NAMESPACE_APPLICATION)).thenReturn(NAMESPACE_APPLICATION);

    com.google.common.collect.Multimap<String, String> watchKeysMap = com.google.common.collect.HashMultimap.create();
    watchKeysMap.put(NAMESPACE_APPLICATION, watchKey);
    when(watchKeysUtil.assembleAllWatchKeys(eq(APP_ID), eq(CLUSTER_NAME), any(), any()))
        .thenReturn(watchKeysMap);
    when(releaseMessageServiceWithCache.findLatestReleaseMessagesGroupByMessages(any()))
        .thenReturn(java.util.Collections.emptyList());

    NotificationControllerV2 notificationController = new NotificationControllerV2(
        watchKeysUtil, releaseMessageServiceWithCache, entityManagerUtil, namespaceUtil,
        new com.google.gson.Gson(), bizConfig);

    String notificationsJson = String.format(
        "[{\"namespaceName\":\"%s\",\"notificationId\":%d}]", NAMESPACE_APPLICATION, clientNotificationId);

    DeferredResult<ResponseEntity<List<ApolloConfigNotification>>> deferredResult1 =
        notificationController.pollNotification(APP_ID, CLUSTER_NAME, notificationsJson, null, "127.0.0.1");
    DeferredResult<ResponseEntity<List<ApolloConfigNotification>>> deferredResult2 =
        notificationController.pollNotification(APP_ID, CLUSTER_NAME, notificationsJson, null, "127.0.0.2");
    DeferredResult<ResponseEntity<List<ApolloConfigNotification>>> deferredResult3 =
        notificationController.pollNotification(APP_ID, CLUSTER_NAME, notificationsJson, null, "127.0.0.3");

    ReleaseMessage releaseMessage = new ReleaseMessage(watchKey);
    releaseMessage.setId(newReleaseMessageId);

    notificationController.handleMessage(releaseMessage, Topics.APOLLO_RELEASE_TOPIC);

    await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
      assertThat(deferredResult1.hasResult()).isTrue();
      assertThat(deferredResult2.hasResult()).isTrue();
      assertThat(deferredResult3.hasResult()).isTrue();

      ResponseEntity<List<ApolloConfigNotification>> response1 =
          (ResponseEntity<List<ApolloConfigNotification>>) deferredResult1.getResult();
      ResponseEntity<List<ApolloConfigNotification>> response2 =
          (ResponseEntity<List<ApolloConfigNotification>>) deferredResult2.getResult();
      ResponseEntity<List<ApolloConfigNotification>> response3 =
          (ResponseEntity<List<ApolloConfigNotification>>) deferredResult3.getResult();

      assertThat(response1.getStatusCode()).isEqualTo(HttpStatus.OK);
      assertThat(response2.getStatusCode()).isEqualTo(HttpStatus.OK);
      assertThat(response3.getStatusCode()).isEqualTo(HttpStatus.OK);

      assertThat(response1.getBody().get(0).getNotificationId()).isEqualTo(newReleaseMessageId);
      assertThat(response2.getBody().get(0).getNotificationId()).isEqualTo(newReleaseMessageId);
      assertThat(response3.getBody().get(0).getNotificationId()).isEqualTo(newReleaseMessageId);
    });
  }

  // ==================== Helper Methods ====================

  private Namespace createMockNamespace(String appId, String clusterName, String namespaceName) {
    Namespace namespace = mock(Namespace.class);
    when(namespace.getAppId()).thenReturn(appId);
    when(namespace.getClusterName()).thenReturn(clusterName);
    when(namespace.getNamespaceName()).thenReturn(namespaceName);
    return namespace;
  }

  private Release createMockRelease(String appId, String clusterName, String namespaceName) {
    Release release = mock(Release.class);
    when(release.getAppId()).thenReturn(appId);
    when(release.getClusterName()).thenReturn(clusterName);
    when(release.getNamespaceName()).thenReturn(namespaceName);
    when(release.getName()).thenReturn(RELEASE_NAME);
    when(release.getComment()).thenReturn(RELEASE_COMMENT);
    when(release.getConfigurations()).thenReturn("{\"key1\":\"value1\",\"key2\":\"value2\"}");
    when(release.isAbandoned()).thenReturn(false);
    return release;
  }
}
