# zhouda-zk-register

基于 ZooKeeper 的微服务注册中心，提供微服务注册、注销、实例发现和变更监听。

## 核心能力

- 使用 ZooKeeper 临时节点注册服务实例，进程退出、会话关闭或会话超时后自动移除。
- 按服务名查询实例列表，返回类型安全的 `ServiceInstance`。
- 支持 `WATCH`、`POLL`、`NONE` 三种发现模式。
- 支持运行期更新服务地址、端口和扩展属性。
- ZooKeeper 会话恢复后自动重新注册实例并恢复 Watch。
- 支持 Digest 认证和自定义 ACL。
- 服务名、实例 ID 使用 URL Safe Base64 编码为 ZNode 路径片段，避免路径字符冲突。

## 环境要求

- JDK 17 或更高版本
- Maven 3.9.x
- ZooKeeper 3.9.5

## 构建与测试

```bash
mvn clean verify
```

测试使用嵌入式 ZooKeeper，不需要额外启动 ZooKeeper 服务。

## Maven 依赖

```xml
<dependency>
  <groupId>com.zhouda</groupId>
  <artifactId>zhouda-zk-register</artifactId>
  <version>1.0.0</version>
</dependency>
```

## 快速开始

下面的示例注册一个订单服务实例，并在注册期间查询、更新实例信息。

```java
import com.zhouda.zkregister.Mode;
import com.zhouda.zkregister.ServiceDiscovery;
import com.zhouda.zkregister.ServiceInstance;
import com.zhouda.zkregister.ServiceMetadata;
import com.zhouda.zkregister.ServiceRegistration;

import java.util.Map;

public class RegistryExample {
  public static void main(String[] args) {
    try (ServiceDiscovery discovery =
             new ServiceDiscovery("127.0.0.1:2181", "order-platform", Mode.WATCH)) {
      discovery.start();

      ServiceMetadata metadata = new ServiceMetadata(
          "order-service", "10.0.0.8", 8080, Map.of("version", "1.0", "zone", "a"));

      try (ServiceRegistration registration = discovery.register("order-1", metadata)) {
        for (ServiceInstance instance : discovery.findAllServices()) {
          System.out.println(instance.serviceId() + " -> "
              + instance.host() + ":" + instance.port());
        }

        registration.update(new ServiceMetadata(
            "order-service", "10.0.0.8", 8081, Map.of("version", "2.0", "zone", "a")));
      }
    }
  }
}
```

`ServiceRegistration.close()` 会删除对应的临时节点。关闭 `ServiceDiscovery` 会关闭 ZooKeeper 会话，并清理该会话创建的所有临时节点。

## 服务生命周期封装

`MyService` 将服务注册与业务服务启动、停止绑定，适合直接放进微服务的生命周期管理中。

```java
import com.zhouda.zkregister.Mode;
import com.zhouda.zkregister.MyService;
import com.zhouda.zkregister.ServiceDiscovery;
import com.zhouda.zkregister.ServiceMetadata;

public class ServiceLifecycleExample {
  public static void main(String[] args) {
    try (ServiceDiscovery discovery =
             new ServiceDiscovery("127.0.0.1:2181", "order-platform", Mode.NONE)) {
      discovery.start();

      ServiceMetadata metadata = new ServiceMetadata(
          "order-service", "10.0.0.8", 8080);

      try (MyService service = new MyService(discovery, "order-1", metadata)) {
        service.start();
        System.out.println("running=" + service.isRunning());
      }
    }
  }
}
```

## 发现模式

| 模式 | 行为 | 适用场景 |
| --- | --- | --- |
| `NONE` | 不安装 Watch，也不启动轮询；每次 `findAllServices()` 直接读取 ZooKeeper | 调用量低、只需要按需查询 |
| `WATCH` | 安装子节点和数据 Watch，变更后重新安装 Watch 并发布完整实例快照 | 实例规模有限、需要及时感知上下线 |
| `POLL` | 按固定间隔读取并发布完整实例快照，不安装 Watch | 消费者很多，希望避免 Watch 惊群 |

`WATCH` 和 `POLL` 模式都可以订阅变更。监听回调接收的是**当前完整快照**，不是增量事件；订阅后不会立即推送初始快照，可在订阅后调用一次 `findAllServices()` 获取初始列表。

```java
import com.zhouda.zkregister.Mode;
import com.zhouda.zkregister.ServiceDiscovery;
import com.zhouda.zkregister.ServiceInstance;
import com.zhouda.zkregister.ServiceSubscription;

import java.util.List;

public class WatchExample {
  public static void main(String[] args) {
    try (ServiceDiscovery discovery = ServiceDiscovery
        .builder("127.0.0.1:2181", "order-platform")
        .withMode(Mode.WATCH)
        .withSessionTimeout(java.time.Duration.ofSeconds(30))
        .withConnectionTimeout(java.time.Duration.ofSeconds(10))
        .build()) {
      discovery.start();

      try (ServiceSubscription subscription = discovery.subscribe(WatchExample::printServices)) {
        printServices(discovery.findAllServices());
      }
    }
  }

  private static void printServices(List<ServiceInstance> services) {
    for (ServiceInstance instance : services) {
      System.out.println(instance.serviceName() + " / " + instance.serviceId()
          + " -> " + instance.host() + ":" + instance.port());
    }
  }
}
```

监听器在内部调度线程执行。监听器应快速完成处理并自行捕获业务异常，不要在一次回调中执行长时间阻塞操作。

`POLL` 模式可通过 Builder 调整间隔：

```java
import com.zhouda.zkregister.Mode;
import com.zhouda.zkregister.ServiceDiscovery;

ServiceDiscovery discovery = ServiceDiscovery
    .builder("127.0.0.1:2181", "order-platform")
    .withMode(Mode.POLL)
    .withPollInterval(java.time.Duration.ofSeconds(5))
    .build();
```

## 会话恢复

每个注册实例都是临时节点。网络断线但会话仍有效时，ZooKeeper 客户端会自动重连；会话超时后，旧临时节点和 Watch 被移除，本项目在重新建立连接时：

1. 重新创建仍处于活动状态的注册实例。
2. 重新安装服务根节点、服务节点和实例数据 Watch。
3. 发布恢复后的完整实例快照。

恢复期间，同步查询可能等待连接或抛出 `ZkRegisterException`。调用方应结合超时和重试策略处理，不应把一次查询失败直接视为服务全部下线。

## ZNode 结构

默认布局如下：

```text
/zhouda-register/{base64url(cluster)}/services
/zhouda-register/{base64url(cluster)}/services/{base64url(serviceName)}
/zhouda-register/{base64url(cluster)}/services/{base64url(serviceName)}/{base64url(serviceId)}
```

- 前两层是持久节点。
- 实例节点是临时节点，数据为 `ServiceInstance` 的 JSON。
- Base64 使用 URL Safe 编码并省略 `=` 填充。
- 同一集群内 `serviceId` 必须唯一，不允许两个会话注册相同 ID。
- 已注册实例不能修改 `serviceName`；地址、端口和属性可以在运行期更新。

## 认证与 ACL

默认使用 `OPEN_ACL_UNSAFE`，仅适用于隔离的测试网络。生产环境应配置认证和 ACL，限制注册中心的读写权限。

Digest ACL 的 ID 使用密码摘要，而不是明文密码：

```java
import com.zhouda.zkregister.Mode;
import com.zhouda.zkregister.ServiceDiscovery;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.data.Id;
import org.apache.zookeeper.server.auth.DigestAuthenticationProvider;

import java.nio.charset.StandardCharsets;
import java.util.List;

public class SecureRegistryExample {
  public static ServiceDiscovery create() throws Exception {
    String credentials = "registry-user:change-me";
    ACL acl = new ACL(
        ZooDefs.Perms.ALL,
        new Id("digest", DigestAuthenticationProvider.generateDigest(credentials)));

    return ServiceDiscovery
        .builder("127.0.0.1:2181", "order-platform")
        .withMode(Mode.WATCH)
        .withAuthInfo("digest", credentials.getBytes(StandardCharsets.UTF_8))
        .withAcl(List.of(acl))
        .build();
  }
}
```

示例密码仅用于说明，实际部署应从密钥管理设施注入，并通过 TLS、网络策略和最小权限 ACL 保护 ZooKeeper。

## 异常与资源管理

- 所有 ZooKeeper、序列化和校验失败统一抛出 `ZkRegisterException`。
- 重复注册、已关闭注册中心、已关闭注册句柄会立即失败。
- 注销时如果 ZooKeeper 不可用，`close()` 会抛出异常并保留注册句柄，可在连接恢复后重试，避免静默留下陈旧实例。
- `ServiceDiscovery`、`ServiceRegistration`、`ServiceSubscription` 和 `MyService` 都实现 `AutoCloseable`，建议使用 try-with-resources。
- 本项目不维护无上限的本地服务缓存；`findAllServices()` 每次返回只读的即时快照。

## 测试覆盖

当前集成测试覆盖：

- 服务注册、查询和类型化元数据。
- 主动注销、幂等关闭和同一 ID 重新注册。
- 重复服务 ID 拒绝。
- 地址、端口和扩展属性更新。
- 多服务隔离。
- 服务名和实例 ID 的路径编码。
- `WATCH` 模式新增、更新、删除快照。
- `POLL` 周期快照。
- 单个监听器异常不影响其他监听器。
- 关闭注册中心后临时节点自动清理。
- ZooKeeper 重启和会话超时后的注册、Watch 恢复。
- Digest 认证与 ACL。
- 参数校验和关闭后的生命周期约束。

## 许可证

本项目包含按 Apache License 2.0 许可的注册发现实现改动，原始许可头和修改说明已保留。完整许可见 [LICENSE](LICENSE)，第三方归属见 [NOTICE](NOTICE)。
