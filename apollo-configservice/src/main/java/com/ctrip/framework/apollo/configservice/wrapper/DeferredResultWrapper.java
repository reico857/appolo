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
package com.ctrip.framework.apollo.configservice.wrapper;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;

import com.ctrip.framework.apollo.core.dto.ApolloConfigNotification;
import com.ctrip.framework.apollo.core.dto.ApolloNotificationMessages;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.lang.NonNull;
import org.springframework.util.CollectionUtils;
import org.springframework.web.context.request.async.DeferredResult;

import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * @author Jason Song(song_s@ctrip.com)
 */
public class DeferredResultWrapper implements Comparable<DeferredResultWrapper> {
  private static final ResponseEntity<List<ApolloConfigNotification>> NOT_MODIFIED_RESPONSE_LIST =
      new ResponseEntity<>(HttpStatus.NOT_MODIFIED);

  private final long createTimeInMilli;
  private final long timeoutInMilli;
  private final DeferredResult<ResponseEntity<List<ApolloConfigNotification>>> result;
  private Map<String, String> normalizedNamespaceNameToOriginalNamespaceName;

  public DeferredResultWrapper(long timeoutInMilli) {
    this.createTimeInMilli = System.currentTimeMillis();
    this.timeoutInMilli = timeoutInMilli;
    this.result = new DeferredResult<>(timeoutInMilli, NOT_MODIFIED_RESPONSE_LIST);
  }

  public void recordNamespaceNameNormalizedResult(String originalNamespaceName,
      String normalizedNamespaceName) {
    if (normalizedNamespaceNameToOriginalNamespaceName == null) {
      normalizedNamespaceNameToOriginalNamespaceName = Maps.newHashMap();
    }
    normalizedNamespaceNameToOriginalNamespaceName.put(normalizedNamespaceName,
        originalNamespaceName);
  }

  public void onTimeout(Runnable timeoutCallback) {
    result.onTimeout(timeoutCallback);
  }

  public void onCompletion(Runnable completionCallback) {
    result.onCompletion(completionCallback);
  }

  public void onError(Consumer<Throwable> errorCallback) {
    result.onError(errorCallback);
  }

  public boolean setResult(ApolloConfigNotification notification) {
    return setResult(Lists.newArrayList(notification));
  }

  public boolean setResult(List<ApolloConfigNotification> notifications) {
    return result.setResult(new ResponseEntity<>(copyNotifications(notifications), HttpStatus.OK));
  }

  public boolean setNotModified() {
    return result.setResult(NOT_MODIFIED_RESPONSE_LIST);
  }

  public boolean isDone() {
    return result.isSetOrExpired();
  }

  public boolean isExpired(long currentTimeInMilli, long gracePeriodInMilli) {
    return currentTimeInMilli - createTimeInMilli >= timeoutInMilli + gracePeriodInMilli;
  }

  public DeferredResult<ResponseEntity<List<ApolloConfigNotification>>> getResult() {
    return result;
  }

  @Override
  public int compareTo(@NonNull DeferredResultWrapper deferredResultWrapper) {
    return Integer.compare(this.hashCode(), deferredResultWrapper.hashCode());
  }

  private List<ApolloConfigNotification> copyNotifications(
      List<ApolloConfigNotification> notifications) {
    if (CollectionUtils.isEmpty(notifications)) {
      return notifications;
    }

    List<ApolloConfigNotification> copiedNotifications =
        Lists.newArrayListWithCapacity(notifications.size());

    for (ApolloConfigNotification notification : notifications) {
      ApolloConfigNotification copiedNotification =
          new ApolloConfigNotification(notification.getNamespaceName(),
              notification.getNotificationId());
      ApolloNotificationMessages messages = notification.getMessages();
      if (messages != null && messages.getDetails() != null) {
        messages.getDetails().forEach(copiedNotification::addMessage);
      }
      if (normalizedNamespaceNameToOriginalNamespaceName != null
          && normalizedNamespaceNameToOriginalNamespaceName
          .containsKey(copiedNotification.getNamespaceName())) {
        copiedNotification.setNamespaceName(
            normalizedNamespaceNameToOriginalNamespaceName.get(copiedNotification.getNamespaceName()));
      }
      copiedNotifications.add(copiedNotification);
    }

    return copiedNotifications;
  }
}
