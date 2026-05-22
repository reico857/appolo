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
package com.ctrip.framework.apollo.biz.message;

import com.google.common.collect.Maps;
import com.google.common.collect.Lists;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.transaction.annotation.Transactional;

import java.util.Calendar;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.util.CollectionUtils;

import com.ctrip.framework.apollo.biz.config.BizConfig;
import com.ctrip.framework.apollo.biz.entity.ReleaseMessage;
import com.ctrip.framework.apollo.biz.repository.ReleaseMessageRepository;
import com.ctrip.framework.apollo.core.utils.ApolloThreadFactory;
import com.ctrip.framework.apollo.tracer.Tracer;
import com.ctrip.framework.apollo.tracer.spi.Transaction;

/**
 * @author Jason Song(song_s@ctrip.com)
 */
public class ReleaseMessageScanner implements InitializingBean {
  private static final Logger logger = LoggerFactory.getLogger(ReleaseMessageScanner.class);
  private static final int missingReleaseMessageMaxAge = 10; 
  private static final long CLEANUP_INTERVAL_IN_HOURS = 24; // 清理旧消息的间隔，小时
  
  private final BizConfig bizConfig;
  private final ReleaseMessageRepository releaseMessageRepository;
  private int databaseScanInterval;
  private int scanBatchSize;
  private final List<ReleaseMessageListener> listeners;
  private final ScheduledExecutorService scanExecutorService;
  private final ExecutorService processExecutorService;
  private final Map<Long, Integer> missingReleaseMessages; 
  private long maxIdScanned;
  private long lastCleanupTime;

  public ReleaseMessageScanner(final BizConfig bizConfig,
      final ReleaseMessageRepository releaseMessageRepository) {
    this.bizConfig = bizConfig;
    this.releaseMessageRepository = releaseMessageRepository;
    listeners = Lists.newCopyOnWriteArrayList();
    scanExecutorService = Executors.newScheduledThreadPool(1,
        ApolloThreadFactory.create("ReleaseMessageScanner", true));
    processExecutorService = Executors.newFixedThreadPool(2,
        ApolloThreadFactory.create("ReleaseMessageProcessor", true));
    missingReleaseMessages = Maps.newHashMap();
    lastCleanupTime = System.currentTimeMillis();
  }

  @Override
  public void afterPropertiesSet() throws Exception {
    databaseScanInterval = bizConfig.releaseMessageScanIntervalInMilli();
    scanBatchSize = bizConfig.releaseMessageScanBatchSize();
    maxIdScanned = loadLargestMessageId();
    scanExecutorService.scheduleWithFixedDelay(() -> {
      Transaction transaction =
          Tracer.newTransaction("Apollo.ReleaseMessageScanner", "scanMessage");
      try {
        scanMissingMessages();
        scanMessages();
        cleanupOldMessagesIfNeeded();
        transaction.setStatus(Transaction.SUCCESS);
      } catch (Throwable ex) {
        transaction.setStatus(ex);
        logger.error("Scan and send message failed", ex);
      } finally {
        transaction.complete();
      }
    }, databaseScanInterval, databaseScanInterval, TimeUnit.MILLISECONDS);

  }

  /**
   * add message listener for release message
   * @param listener
   */
  public void addMessageListener(ReleaseMessageListener listener) {
    if (!listeners.contains(listener)) {
      listeners.add(listener);
    }
  }

  /**
   * Scan messages, continue scanning until there is no more messages
   */
  private void scanMessages() {
    boolean hasMoreMessages = true;
    while (hasMoreMessages && !Thread.currentThread().isInterrupted()) {
      hasMoreMessages = scanAndSendMessages();
    }
  }

  /**
   * scan messages and send
   *
   * @return whether there are more messages
   */
  private boolean scanAndSendMessages() {
    Pageable pageable = PageRequest.of(0, scanBatchSize);
    List<ReleaseMessage> releaseMessages =
        releaseMessageRepository.findByIdGreaterThanOrderByIdAsc(maxIdScanned, pageable);
    if (CollectionUtils.isEmpty(releaseMessages)) {
      return false;
    }
    fireMessageScannedAsync(releaseMessages);
    int messageScanned = releaseMessages.size();
    long newMaxIdScanned = releaseMessages.get(messageScanned - 1).getId();
    // check id gaps, possible reasons are release message not committed yet or already rolled back
    if (newMaxIdScanned - maxIdScanned > messageScanned) {
      recordMissingReleaseMessageIds(releaseMessages, maxIdScanned);
    }
    maxIdScanned = newMaxIdScanned;
    return messageScanned == scanBatchSize;
  }

  private void scanMissingMessages() {
    Set<Long> missingReleaseMessageIds = missingReleaseMessages.keySet();
    Iterable<ReleaseMessage> releaseMessages =
        releaseMessageRepository.findAllById(missingReleaseMessageIds);
    fireMessageScannedAsync(releaseMessages);
    releaseMessages.forEach(releaseMessage -> {
      missingReleaseMessageIds.remove(releaseMessage.getId());
    });
    growAndCleanMissingMessages();
  }

  private void growAndCleanMissingMessages() {
    Iterator<Entry<Long, Integer>> iterator = missingReleaseMessages.entrySet().iterator();
    while (iterator.hasNext()) {
      Entry<Long, Integer> entry = iterator.next();
      if (entry.getValue() > missingReleaseMessageMaxAge) {
        iterator.remove();
      } else {
        entry.setValue(entry.getValue() + 1);
      }
    }
  }

  private void recordMissingReleaseMessageIds(List<ReleaseMessage> messages, long startId) {
    for (ReleaseMessage message : messages) {
      long currentId = message.getId();
      if (currentId - startId > 1) {
        for (long i = startId + 1; i < currentId; i++) {
          missingReleaseMessages.putIfAbsent(i, 1);
        }
      }
      startId = currentId;
    }
  }

  /**
   * find largest message id as the current start point
   * @return current largest message id
   */
  private long loadLargestMessageId() {
    ReleaseMessage releaseMessage = releaseMessageRepository.findTopByOrderByIdDesc();
    return releaseMessage == null ? 0 : releaseMessage.getId();
  }

  /**
   * Notify listeners with messages loaded asynchronously
   * @param messages
   */
  private void fireMessageScannedAsync(Iterable<ReleaseMessage> messages) {
    processExecutorService.submit(() -> {
      fireMessageScanned(messages);
    });
  }

  /**
   * Notify listeners with messages loaded
   * @param messages
   */
  private void fireMessageScanned(Iterable<ReleaseMessage> messages) {
    for (ReleaseMessage message : messages) {
      for (ReleaseMessageListener listener : listeners) {
        try {
          listener.handleMessage(message, Topics.APOLLO_RELEASE_TOPIC);
        } catch (Throwable ex) {
          Tracer.logError(ex);
          logger.error("Failed to invoke message listener {}", listener.getClass(), ex);
        }
      }
    }
  }

  /**
   * Cleanup old messages if needed
   */
  private void cleanupOldMessagesIfNeeded() {
    long now = System.currentTimeMillis();
    long hoursSinceLastCleanup = TimeUnit.MILLISECONDS.toHours(now - lastCleanupTime);
    if (hoursSinceLastCleanup >= CLEANUP_INTERVAL_IN_HOURS) {
      cleanupOldMessages();
      lastCleanupTime = now;
    }
  }

  /**
   * Cleanup old release messages
   */
  @Transactional
  private void cleanupOldMessages() {
    try {
      int retentionDays = bizConfig.releaseMessageRetentionDays();
      Calendar calendar = Calendar.getInstance();
      calendar.add(Calendar.DAY_OF_MONTH, -retentionDays);
      Date beforeDate = calendar.getTime();
      
      int deletedCount = releaseMessageRepository.deleteByDataChangeLastModifiedTimeBefore(beforeDate);
      logger.info("Cleaned up {} old release messages older than {}", deletedCount, beforeDate);
    } catch (Exception ex) {
      logger.error("Failed to cleanup old release messages", ex);
      Tracer.logError(ex);
    }
  }
}