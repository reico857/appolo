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
package com.ctrip.framework.apollo.configservice.controller;

import com.ctrip.framework.apollo.biz.config.BizConfig;
import com.ctrip.framework.apollo.biz.entity.ReleaseMessage;
import com.ctrip.framework.apollo.biz.message.ReleaseMessageListener;
import com.ctrip.framework.apollo.biz.message.Topics;
import com.ctrip.framework.apollo.biz.utils.EntityManagerUtil;
import com.ctrip.framework.apollo.biz.utils.ReleaseMessageKeyGenerator;
import com.ctrip.framework.apollo.common.exception.BadRequestException;
import com.ctrip.framework.apollo.configservice.service.ReleaseMessageServiceWithCache;
import com.ctrip.framework.apollo.configservice.util.NamespaceUtil;
import com.ctrip.framework.apollo.configservice.util.WatchKeysUtil;
import com.ctrip.framework.apollo.configservice.wrapper.CaseInsensitiveMultimapWrapper;
import com.ctrip.framework.apollo.configservice.wrapper.DeferredResultWrapper;
import com.ctrip.framework.apollo.core.ConfigConsts;
import com.ctrip.framework.apollo.core.dto.ApolloConfigNotification;
import com.ctrip.framework.apollo.core.utils.ApolloThreadFactory;
import com.ctrip.framework.apollo.tracer.Tracer;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;
import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.util.CollectionUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.request.async.DeferredResult;

import java.lang.reflect.Type;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * @author Jason Song(song_s@ctrip.com)
 */
@RestController
@RequestMapping("/notifications/v2")
public class NotificationControllerV2 implements ReleaseMessageListener {
  private static final Logger logger = LoggerFactory.getLogger(NotificationControllerV2.class);
  private static final long LONG_POLLING_CLEANUP_INTERVAL_IN_MILLI = 1000;
  private static final long LONG_POLLING_CLEANUP_GRACE_IN_MILLI = 10000;
  private final CaseInsensitiveMultimapWrapper<DeferredResultWrapper> deferredResults =
      new CaseInsensitiveMultimapWrapper<>(Maps.newConcurrentMap(), Sets::newConcurrentHashSet);
  private final Map<DeferredResultWrapper, Set<String>> activeDeferredResults =
      Maps.newConcurrentMap();

  private static final Type notificationsTypeReference =
      new TypeToken<List<ApolloConfigNotification>>() {}.getType();

  private final ExecutorService largeNotificationBatchExecutorService;
  private final ScheduledExecutorService longPollingCleanupExecutorService;

  private final WatchKeysUtil watchKeysUtil;
  private final ReleaseMessageServiceWithCache releaseMessageService;
  private final EntityManagerUtil entityManagerUtil;
  private final NamespaceUtil namespaceUtil;
  private final Gson gson;
  private final BizConfig bizConfig;

  public NotificationControllerV2(final WatchKeysUtil watchKeysUtil,
      final ReleaseMessageServiceWithCache releaseMessageService,
      final EntityManagerUtil entityManagerUtil, final NamespaceUtil namespaceUtil, final Gson gson,
      final BizConfig bizConfig) {
    int notificationExecutorThreads = Math.max(2,
        Math.min(Runtime.getRuntime().availableProcessors(), 4));
    largeNotificationBatchExecutorService = Executors.newFixedThreadPool(
        notificationExecutorThreads,
        ApolloThreadFactory.create("NotificationControllerV2", true));
    longPollingCleanupExecutorService = Executors.newScheduledThreadPool(1,
        ApolloThreadFactory.create("NotificationControllerV2Cleanup", true));
    this.watchKeysUtil = watchKeysUtil;
    this.releaseMessageService = releaseMessageService;
    this.entityManagerUtil = entityManagerUtil;
    this.namespaceUtil = namespaceUtil;
    this.gson = gson;
    this.bizConfig = bizConfig;
    longPollingCleanupExecutorService.scheduleWithFixedDelay(
        this::cleanCompletedDeferredResultsSafely,
        LONG_POLLING_CLEANUP_INTERVAL_IN_MILLI,
        LONG_POLLING_CLEANUP_INTERVAL_IN_MILLI,
        TimeUnit.MILLISECONDS);
  }

  @GetMapping
  public DeferredResult<ResponseEntity<List<ApolloConfigNotification>>> pollNotification(
      @RequestParam(value = "appId") String appId, @RequestParam(value = "cluster") String cluster,
      @RequestParam(value = "notifications") String notificationsAsString,
      @RequestParam(value = "dataCenter", required = false) String dataCenter,
      @RequestParam(value = "ip", required = false) String clientIp) {
    List<ApolloConfigNotification> notifications = null;

    try {
      notifications = gson.fromJson(notificationsAsString, notificationsTypeReference);
    } catch (Throwable ex) {
      Tracer.logError(ex);
    }

    if (CollectionUtils.isEmpty(notifications)) {
      throw BadRequestException.invalidNotificationsFormat(notificationsAsString);
    }

    Map<String, ApolloConfigNotification> filteredNotifications =
        filterNotifications(appId, notifications);

    if (CollectionUtils.isEmpty(filteredNotifications)) {
      throw BadRequestException.invalidNotificationsFormat(notificationsAsString);
    }

    DeferredResultWrapper deferredResultWrapper =
        new DeferredResultWrapper(bizConfig.longPollingTimeoutInMilli());
    Set<String> namespaces = Sets.newHashSetWithExpectedSize(filteredNotifications.size());
    Map<String, Long> clientSideNotifications =
        Maps.newHashMapWithExpectedSize(filteredNotifications.size());

    for (Map.Entry<String, ApolloConfigNotification> notificationEntry : filteredNotifications
        .entrySet()) {
      String normalizedNamespace = notificationEntry.getKey();
      ApolloConfigNotification notification = notificationEntry.getValue();
      namespaces.add(normalizedNamespace);
      clientSideNotifications.put(normalizedNamespace, notification.getNotificationId());
      if (!Objects.equals(notification.getNamespaceName(), normalizedNamespace)) {
        deferredResultWrapper.recordNamespaceNameNormalizedResult(notification.getNamespaceName(),
            normalizedNamespace);
      }
    }

    Multimap<String, String> watchedKeysMap =
        watchKeysUtil.assembleAllWatchKeys(appId, cluster, namespaces, dataCenter);

    Set<String> watchedKeys = Sets.newHashSet(watchedKeysMap.values());

    deferredResultWrapper.onTimeout(() -> {
      logWatchedKeys(watchedKeys, "Apollo.LongPoll.TimeOutKeys");
      deferredResultWrapper.setNotModified();
    });

    deferredResultWrapper.onCompletion(
        () -> unregisterDeferredResult(deferredResultWrapper, watchedKeys,
            "Apollo.LongPoll.CompletedKeys"));

    deferredResultWrapper.onError(throwable -> {
      Tracer.logError(throwable);
      logger.error(
          "Long polling request failed, appId: {}, cluster: {}, namespaces: {}, datacenter: {}",
          appId, cluster, namespaces, dataCenter, throwable);
      deferredResultWrapper.setNotModified();
      unregisterDeferredResult(deferredResultWrapper, watchedKeys, "Apollo.LongPoll.ErrorKeys");
    });

    activeDeferredResults.put(deferredResultWrapper, watchedKeys);

    for (String key : watchedKeys) {
      this.deferredResults.put(key, deferredResultWrapper);
    }

    logWatchedKeys(watchedKeys, "Apollo.LongPoll.RegisteredKeys");
    logger.debug("Listening {} from appId: {}, cluster: {}, namespace: {}, datacenter: {}",
        watchedKeys, appId, cluster, namespaces, dataCenter);

    List<ReleaseMessage> latestReleaseMessages;
    try {
      latestReleaseMessages =
          releaseMessageService.findLatestReleaseMessagesGroupByMessages(watchedKeys);
    } finally {
      entityManagerUtil.closeEntityManager();
    }

    List<ApolloConfigNotification> newNotifications = getApolloConfigNotifications(namespaces,
        clientSideNotifications, watchedKeysMap, latestReleaseMessages);

    if (!CollectionUtils.isEmpty(newNotifications)) {
      deferredResultWrapper.setResult(newNotifications);
    }

    return deferredResultWrapper.getResult();
  }

  private Map<String, ApolloConfigNotification> filterNotifications(String appId,
      List<ApolloConfigNotification> notifications) {
    Map<String, ApolloConfigNotification> filteredNotifications = Maps.newHashMap();
    for (ApolloConfigNotification notification : notifications) {
      if (Strings.isNullOrEmpty(notification.getNamespaceName())) {
        continue;
      }
      String originalNamespace = namespaceUtil.filterNamespaceName(notification.getNamespaceName());
      notification.setNamespaceName(originalNamespace);
      String normalizedNamespace = namespaceUtil.normalizeNamespace(appId, originalNamespace);

      if (filteredNotifications.containsKey(normalizedNamespace) && filteredNotifications
          .get(normalizedNamespace).getNotificationId() < notification.getNotificationId()) {
        continue;
      }

      filteredNotifications.put(normalizedNamespace, notification);
    }
    return filteredNotifications;
  }

  private List<ApolloConfigNotification> getApolloConfigNotifications(Set<String> namespaces,
      Map<String, Long> clientSideNotifications, Multimap<String, String> watchedKeysMap,
      List<ReleaseMessage> latestReleaseMessages) {
    List<ApolloConfigNotification> newNotifications = Lists.newArrayList();
    if (!CollectionUtils.isEmpty(latestReleaseMessages)) {
      Map<String, Long> latestNotifications = Maps.newHashMap();
      for (ReleaseMessage releaseMessage : latestReleaseMessages) {
        latestNotifications.put(releaseMessage.getMessage(), releaseMessage.getId());
      }

      for (String namespace : namespaces) {
        long clientSideId = clientSideNotifications.get(namespace);
        long latestId = ConfigConsts.NOTIFICATION_ID_PLACEHOLDER;
        Collection<String> namespaceWatchedKeys = watchedKeysMap.get(namespace);
        for (String namespaceWatchedKey : namespaceWatchedKeys) {
          long namespaceNotificationId = latestNotifications.getOrDefault(namespaceWatchedKey,
              ConfigConsts.NOTIFICATION_ID_PLACEHOLDER);
          if (namespaceNotificationId > latestId) {
            latestId = namespaceNotificationId;
          }
        }
        if (latestId > clientSideId) {
          ApolloConfigNotification notification = new ApolloConfigNotification(namespace, latestId);
          namespaceWatchedKeys.stream().filter(latestNotifications::containsKey)
              .forEach(namespaceWatchedKey -> notification.addMessage(namespaceWatchedKey,
                  latestNotifications.get(namespaceWatchedKey)));
          newNotifications.add(notification);
        }
      }
    }
    return newNotifications;
  }

  @Override
  public void handleMessage(ReleaseMessage message, String channel) {
    logger.info("message received - channel: {}, message: {}", channel, message);

    String content = message.getMessage();
    Tracer.logEvent("Apollo.LongPoll.Messages", content);
    if (!Topics.APOLLO_RELEASE_TOPIC.equals(channel) || Strings.isNullOrEmpty(content)) {
      return;
    }

    String changedNamespace = retrieveNamespaceFromReleaseMessage.apply(content);

    if (Strings.isNullOrEmpty(changedNamespace)) {
      logger.error("message format invalid - {}", content);
      return;
    }

    if (!deferredResults.containsKey(content)) {
      return;
    }

    List<DeferredResultWrapper> results = Lists.newArrayList(deferredResults.get(content));

    ApolloConfigNotification configNotification =
        new ApolloConfigNotification(changedNamespace, message.getId());
    configNotification.addMessage(content, message.getId());

    if (results.size() > bizConfig.releaseMessageNotificationBatch()) {
      try {
        largeNotificationBatchExecutorService.submit(
            () -> notifyDeferredResultsInBatches(results, content, configNotification));
      } catch (RuntimeException ex) {
        Tracer.logError(ex);
        logger.error("Async long polling notification submission failed for key {}", content, ex);
        notifyDeferredResults(results, content, configNotification);
      }
      return;
    }

    logger.debug("Notify {} clients for key {}", results.size(), content);
    notifyDeferredResults(results, content, configNotification);
    logger.debug("Notification completed");
  }

  private void notifyDeferredResultsInBatches(List<DeferredResultWrapper> results, String content,
      ApolloConfigNotification configNotification) {
    try {
      logger.debug("Async notify {} clients for key {} with batch {}", results.size(), content,
          bizConfig.releaseMessageNotificationBatch());
      for (int i = 0; i < results.size(); i++) {
        if (i > 0 && i % bizConfig.releaseMessageNotificationBatch() == 0) {
          TimeUnit.MILLISECONDS.sleep(bizConfig.releaseMessageNotificationBatchIntervalInMilli());
        }
        notifyDeferredResult(results.get(i), content, configNotification);
      }
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      Tracer.logError(ex);
      logger.error("Async long polling notification interrupted for key {}", content, ex);
      notifyPendingDeferredResults(results, content, configNotification);
    } catch (Throwable ex) {
      Tracer.logError(ex);
      logger.error("Async long polling notification failed for key {}", content, ex);
      notifyPendingDeferredResults(results, content, configNotification);
    }
  }

  private void notifyDeferredResults(List<DeferredResultWrapper> results, String content,
      ApolloConfigNotification configNotification) {
    for (DeferredResultWrapper result : results) {
      notifyDeferredResult(result, content, configNotification);
    }
  }

  private void notifyPendingDeferredResults(List<DeferredResultWrapper> results, String content,
      ApolloConfigNotification configNotification) {
    for (DeferredResultWrapper result : results) {
      if (result.isDone()) {
        continue;
      }
      notifyDeferredResult(result, content, configNotification);
    }
  }

  private void notifyDeferredResult(DeferredResultWrapper deferredResultWrapper, String content,
      ApolloConfigNotification configNotification) {
    if (deferredResultWrapper.isDone()) {
      return;
    }

    try {
      deferredResultWrapper.setResult(configNotification);
    } catch (Throwable ex) {
      Tracer.logError(ex);
      logger.error("Long polling notification failed for key {}", content, ex);
      deferredResultWrapper.setNotModified();
    }
  }

  private void cleanCompletedDeferredResultsSafely() {
    try {
      cleanCompletedDeferredResults();
    } catch (Throwable ex) {
      Tracer.logError(ex);
      logger.error("Long polling cleanup failed", ex);
    }
  }

  private void cleanCompletedDeferredResults() {
    long currentTimeInMilli = System.currentTimeMillis();
    for (Map.Entry<DeferredResultWrapper, Set<String>> entry :
        Lists.newArrayList(activeDeferredResults.entrySet())) {
      DeferredResultWrapper deferredResultWrapper = entry.getKey();
      Set<String> watchedKeys = entry.getValue();

      if (deferredResultWrapper.isDone()) {
        unregisterDeferredResult(deferredResultWrapper, watchedKeys,
            "Apollo.LongPoll.CompletedKeys");
        continue;
      }

      if (!deferredResultWrapper.isExpired(currentTimeInMilli,
          LONG_POLLING_CLEANUP_GRACE_IN_MILLI)) {
        continue;
      }

      logger.warn("Force releasing stale long polling request for keys {}", watchedKeys);
      logWatchedKeys(watchedKeys, "Apollo.LongPoll.FallbackKeys");
      deferredResultWrapper.setNotModified();
      unregisterDeferredResult(deferredResultWrapper, watchedKeys, "Apollo.LongPoll.FallbackKeys");
    }
  }

  private void unregisterDeferredResult(DeferredResultWrapper deferredResultWrapper,
      Set<String> watchedKeys, String eventName) {
    Set<String> activeWatchedKeys = activeDeferredResults.remove(deferredResultWrapper);
    if (activeWatchedKeys == null) {
      return;
    }

    for (String key : activeWatchedKeys) {
      deferredResults.remove(key, deferredResultWrapper);
    }
    logWatchedKeys(watchedKeys, eventName);
  }

  private static final Function<String, String> retrieveNamespaceFromReleaseMessage =
      releaseMessage -> {
        if (Strings.isNullOrEmpty(releaseMessage)) {
          return null;
        }
        List<String> keys = ReleaseMessageKeyGenerator.messageToList(releaseMessage);
        if (CollectionUtils.isEmpty(keys)) {
          return null;
        }
        return keys.get(2);
      };

  private void logWatchedKeys(Set<String> watchedKeys, String eventName) {
    for (String watchedKey : watchedKeys) {
      Tracer.logEvent(eventName, watchedKey);
    }
  }
}
