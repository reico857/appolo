# Apollo 配置发布流程集成测试设计

## 一、架构概述

Apollo 配置发布流程涉及三个核心组件：
1. **AdminService** - 负责接收发布请求，执行配置发布
2. **ConfigService** - 负责接收 ReleaseMessage，通知客户端
3. **Client** - 通过长轮询获取配置变更通知

### 数据流转
```
用户请求 → AdminService → ReleaseService → 数据库(Release)
                                     ↓
                          MessageSender → 数据库(ReleaseMessage)
                                     ↓
                    ReleaseMessageScanner → 扫描数据库
                                     ↓
                    ReleaseMessageListener → 通知
                                     ↓
                    ConfigService → 客户端长轮询
```

## 二、测试设计

### 2.1 测试类结构

**基类**: `AbstractIntegrationTest`
- 使用 Spring Boot Test 框架
- 启用事务回滚，保持测试隔离
- 随机端口启动 Web 环境

**测试类**: `ReleasePipelineIntegrationTest`
- 继承自 AbstractIntegrationTest
- 包含 6 个核心测试场景

### 2.2 Mock 策略

#### 2.2.1 数据库层 Mock
- 不直接 Mock 数据库操作，使用真实数据库（H2）
- 利用 `@Transactional` 和 `@Rollback` 自动清理测试数据
- 关键 Repository 保持真实，确保集成测试有效性

#### 2.2.2 消息监听 Mock
```java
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
```

#### 2.2.3 异常场景 Mock
使用 Mockito Spy 和 DoThrow 模拟异常：
```java
MessageSender mockSender = mock(MessageSender.class);
doThrow(new RuntimeException("DB write failed"))
    .when(mockSender)
    .sendMessage(anyString(), anyString());
```

### 2.3 并发控制
使用 `CountDownLatch` 和 `AtomicReference` 进行并发测试：
```java
CountDownLatch startLatch = new CountDownLatch(1); // 同步启动
CountDownLatch endLatch = new CountDownLatch(threadCount); // 等待结束
AtomicInteger successCount = new AtomicInteger(0); // 统计成功数
```

## 三、测试场景详解

### 3.1 正常发布测试 (testNormalRelease)

**测试目标**: 验证完整的配置发布链路

**测试步骤**:
1. 准备测试 Namespace 和 Item
2. 注册 ReleaseMessageListener 监听消息
3. 调用 ReleaseService.publish() 发布配置
4. 手动触发 MessageSender.sendMessage()
5. 等待监听器收到消息

**关键断言**:
```java
// 断言 Release 创建成功
assertNotNull(release);
assertEquals(testAppId, release.getAppId());

// 断言最新 Release 正确
Release latestRelease = releaseService.findLatestActiveRelease(testNamespace);
assertEquals(release.getId(), latestRelease.getId());

// 断言 ReleaseMessage 正确发送和接收
assertNotNull(receivedMessage);
String expectedMessageKey = ReleaseMessageKeyGenerator.generate(...);
assertEquals(expectedMessageKey, receivedMessage.getMessage());
```

### 3.2 多 Namespace 发布测试 (testMultipleNamespaceRelease)

**测试目标**: 验证同时发布多个 Namespace 时的消息隔离

**测试步骤**:
1. 准备 2 个不同的 Namespace
2. 注册监听器收集所有消息
3. 分别发布两个 Namespace
4. 验证收到的消息数量和内容

**关键断言**:
```java
// 断言两个 Release 都创建成功
assertNotNull(release1);
assertNotNull(release2);
assertNotEquals(release1.getId(), release2.getId());

// 断言收到 2 条消息
assertEquals(2, capturedMessages.size());

// 断言消息 Key 正确
Set<String> expectedKeys = Sets.newHashSet(key1, key2);
Set<String> actualKeys = ...;
assertEquals(expectedKeys, actualKeys);
```

### 3.3 灰度发布测试 (testGrayRelease)

**测试目标**: 验证灰度分支发布流程

**测试步骤**:
1. 创建主 Namespace
2. 创建灰度分支 Namespace
3. 在分支上添加配置项
4. 发布分支配置
5. 验证消息发送

**关键断言**:
```java
// 断言分支创建成功
assertNotNull(branch);
assertEquals("gray-branch", branch.getClusterName());

// 断言分支 Release 创建成功
assertNotNull(grayRelease);
assertEquals("gray-branch", grayRelease.getClusterName());

// 断言消息发送
assertNotNull(capturedMessage.get());
```

### 3.4 并发发布测试 (testConcurrentRelease)

**测试目标**: 验证并发发布时的数据一致性

**测试步骤**:
1. 准备测试 Namespace
2. 启动 N 个线程同时发布
3. 使用 isEmergencyPublish=true 绕过锁检查
4. 统计成功发布数量
5. 验证 Release ID 唯一性

**关键断言**:
```java
// 断言所有线程都成功
assertEquals(threadCount, successCount.get());

// 断言 Release ID 不重复
Set<Long> releaseIds = Sets.newHashSet();
for (Release r : releases) {
  releaseIds.add(r.getId());
}
assertEquals(threadCount, releaseIds.size());

// 断言最新 Release 存在
assertNotNull(releaseService.findLatestActiveRelease(testNamespace));
```

### 3.5 数据库异常测试 - Release 写入失败 (testDatabaseExceptionReleaseMessageFailure)

**测试目标**: 验证 Release 写入失败时的行为

**测试步骤**:
1. Mock ReleaseService.publish() 抛出异常
2. 调用发布
3. 验证异常正确传播

**关键断言**:
```java
@Test(expected = RuntimeException.class)
public void testDatabaseExceptionReleaseMessageFailure() {
  // ...
  spyReleaseService.publish(...); // 抛出异常
}
```

### 3.6 数据库异常测试 - ReleaseMessage 写入失败 (testReleaseMessageSenderException)

**测试目标**: 验证 ReleaseMessage 写入失败时 Release 仍成功创建

**测试步骤**:
1. Mock MessageSender.sendMessage() 抛出异常
2. 执行发布
3. 验证 Release 已创建
4. 验证 MessageSender 抛出异常

**关键断言**:
```java
// Release 应成功创建
assertNotNull(release);

// 发送消息应抛出异常
RuntimeException thrown = null;
try {
  mockSender.sendMessage(...);
} catch (RuntimeException e) {
  thrown = e;
}
assertNotNull(thrown);
assertEquals("DB write failed", thrown.getMessage());
```

## 四、关键组件说明

### 4.1 ReleaseMessageKeyGenerator
生成 ReleaseMessage 的 Key，格式为：`{appId}+{cluster}+{namespaceName}`

### 4.2 ReleaseMessageScanner
- 后台定时扫描数据库
- 调用所有注册的 ReleaseMessageListener
- 支持消息丢失检测和重试

### 4.3 DatabaseMessageSender
- 将 ReleaseMessage 持久化到数据库
- 后台线程清理旧消息
- 支持事务管理

## 五、测试工具类

### 5.1 常用辅助方法
```java
// 创建测试 Namespace
private Namespace createTestNamespace(String appId, String cluster, String namespaceName)

// 准备测试 Item
private void prepareTestItem(Namespace namespace)
```

### 5.2 同步工具
- `CountDownLatch` - 协调并发线程
- `AtomicReference` - 线程安全的引用
- `AtomicInteger` - 线程安全的计数器
- `Collections.synchronizedList()` - 线程安全的列表

## 六、运行测试

### 6.1 运行单个测试类
```bash
./mvnw -Dtest=ReleasePipelineIntegrationTest test
```

### 6.2 运行单个测试方法
```bash
./mvnw -Dtest=ReleasePipelineIntegrationTest#testNormalRelease test
```

### 6.3 运行完整测试套件
```bash
./mvnw test
```

## 七、注意事项

1. **测试隔离**: 使用 `@Transactional` 和 `@Rollback` 确保测试间互不影响
2. **超时处理**: 使用 `CountDownLatch.await(timeout)` 防止测试永久挂起
3. **资源清理**: 测试完成后清理创建的分支等资源
4. **并发安全**: 使用线程安全的数据结构收集结果
5. **异常处理**: 确保异常场景下的行为符合预期
