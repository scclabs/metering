# 架构设计

`Metering`（`scclabs/metering`）以 **Kubernetes Namespace 为租户边界**，面向**通用 Workload**，基于请求配额（`requests`）与资源生命周期产出确定性、无损、防篡改的资源·秒计量账本。本项目**只计量、不计费**：不包含任何单价、货币或金额逻辑，外部系统所需的关联元数据统一通过 `spec.dimensions` 输出。

## 整体数据流

```text
ResourceMeter（Cluster 级策略：选择器、UTC 窗口、PodPolicy、NodeMetering、维度、ledgerMode、Export、Rollup）
    │
    ▼
Informer（白名单投影缓存：Pod / PVC / Service / Node / ResourceQuota / VolumeSnapshot / Namespace）
    │  事件 → 分片过滤 fnv1a64(ns) % S == i → 有界 Worker 队列（--workers）
    ▼
内存计量引擎（每个 ResourceMeter 一个槽位引擎）
    ├─ 提取有效配额（KEP-753 / KEP-2837 / Overhead / DRA / PVC Bound / Snapshot / LB / Node / Quota）
    ├─ ownerReferences 递归溯源根 Workload + 声明式维度
    ├─ 分段常量积分：配额 × 秒（整数秒网格，饱和算术）
    └─ 封账触发：UTC 边界定时器 / 资源删除或终止 / Namespace Terminating / 策略暂停
    │
    ▼ 封账记录（按 ledgerMode 落盘）
    ├─ PerResourceOnSeal → ResourceUsage（每资源每窗口一次性创建）
    ├─ SummaryOnly       → ResourceUsageSummary（Namespace + 分组 + 汇总窗口，sealedThrough 幂等）
    └─ StreamOnly        → 不落盘
    │
    ├─▶ 异步有界导出队列 → 微批（≤ --export-batch-size，每 --export-flush-interval 刷出）→ Webhook / S3 / File
    ├─▶ Prometheus /metrics（抓取时由槽位惰性推算实时用量）
    └─▶ 后台循环（--gc-interval）：导出重试 + TTL 清理（分页 PartialObjectMetadata）
```

## 1. 事件驱动的分段常量积分引擎

- **零中途写入**：窗口内的用量只存在于内存槽位中，窗口内对 etcd 的写入为零。资源的有效配额在两次事件之间恒定，因此用量 = Σ(配额 × 区间秒数)，积分只在事件发生和窗口边界时计算，不需要周期轮询。
- **槽位引擎**：每个 `ResourceMeter` 拥有一个槽位数组，槽位为 88 字节定长无指针结构（`[16]byte` `UIDKey` 索引，`noscan` 零 GC 扫描），Namespace、Workload、维度等字符串经驻留表与双代有界缓存去重存储；时间统一在整数秒网格上计算，结果可复现。
- **多段累积**：窗口内发生配额变化（KEP-753 原地扩缩容、PVC 扩容、LoadBalancer 变更、资源不再匹配选择器等）时，先按旧配额结算前一段，再以新配额开始新的一段。存在多段累积的槽位会以未封账（`windowClosed=false`）`ResourceUsage` 检查点落盘，供重启恢复。
- **饱和算术**：资源·秒乘法与累加采用饱和运算，溢出时钳制在 `int64` 最大值并递增 `metering_usage_saturated_total`，绝不回绕为负数。

## 2. 窗口封账

窗口按 `spec.windowDuration`（整除 `24h`）对齐 UTC 零点。以下任一情况触发封账：

| 触发 | 行为 |
|---|---|
| UTC 窗口边界 | 定时器对所有活跃槽位批量封账（`metering_engine_seal_duration_seconds`），并在下一个窗口继续计量 |
| 资源删除 / 终止 | Informer `DeleteEvent` 或终止状态（Pod 完成/失败、PVC 解绑等）立即封账，Condition 原因为 `ResourceTerminated`；**不向业务 Pod/PVC 注入 Finalizer** |
| Namespace `Terminating` | `SealNamespace` 立即封账该 Namespace 下全部槽位并加入导出队列，发送事件 `NamespaceFlushed` |
| 策略暂停（`spec.paused`） | 以暂停时刻封账全部未封账窗口，恢复前不再累计 |

封账后由 `ledgerMode` 决定写入什么（见 [crd.md](crd.md#5-账本模式ledgermode)），并将记录推入导出队列。

## 3. 重启恢复与分片

- **检查点恢复**：启动时先恢复未封账检查点，再对存活对象从 `max(资源起点, 本分片 settledWindowEnd)` 开始积分。
- **不回补**：绝不回补早于 `status.shards[i].settledWindowEnd` 或策略 `creationTimestamp` 的用量，避免时钟偏移或长时间停机后一次性回补大量历史窗口。
- **优雅停机**：一个感知选主的 Runnable 在**释放租约之前**刷写全部检查点，保证接任实例从一致状态继续。
- **水平分片与超大租户子分片**：`--shard-total=S`、`--shard-index=i`（`-1` 从 `POD_NAME` 的 StatefulSet 序号解析）。默认分片 `i` 只处理满足 `fnv1a64(ns) % S == i` 的 Namespace，`Node` 按其 `tenantNamespaceLabel` 指向的 Namespace 归属；对 `--subshard-namespaces` 指定的超大租户 Namespace，按 `fnv1a64(ns/kind/name) % S == i` 在对象粒度跨全部分片打散。非本分片归属的对象在 Informer Transform 阶段即裁剪为空壳以节省内存。每个分片使用独立租约 `metering.scclabs.dev-shard-<i>`，在账本上标记 `metering.scclabs.dev/shard=<i>`，并只更新 `ResourceMeter.status.shards[]` 中自己的条目。

## 4. 缓存与 API 负载

- **白名单投影**：Pod、PVC、Node、Namespace 等 Informer 通过 Transform 只保留计量所需字段，以及任一 `ResourceMeter.spec.dimensions` 引用到的标签/注解键；`managedFields`、无关注解、容器 env/volume、`node.status.images` 等全部裁剪。
- **禁用账本缓存**：`ResourceUsage`、`ResourceUsageSummary` 与 `Secret` 不建立 Informer 缓存。账本读取走服务端分页；Secret 只从控制器所在 Namespace 非缓存读取，并在进程内缓存 30s。
- **Workload 溯源**：`WorkloadResolver` 沿 `ownerReferences`（优先 `controller: true`）以 `PartialObjectMetadata` 逐层向上解析至根负载，覆盖原生控制器、开源框架（`PyTorchJob`、`RayCluster`、`LeaderWorkerSet` 等）与任意自定义 CRD；缺少 RBAC 时停止在可访问节点并限流发送事件 `OwnerResolutionForbidden`。

## 5. 导出管道

- **异步有界队列**：封账记录进入有界内存队列，按微批（默认 5,000 条，上限 10,000）或每 2s 刷出发送；队列满时丢弃并计数 `metering_export_dropped_total`，被丢弃的记录仍在账本中，由后台循环补发（`StreamOnly` 模式下需关注此指标）。
- **逐 Sink 进度**：账本 `status.exportedSinks` 记录已成功的 Sink，重试只补发失败的 Sink；全部成功后置 `status.exported=true` 与标签 `metering.scclabs.dev/exported=true`，Condition `Exported` 置为 `ExportSucceeded`。
- **Sink 与格式**：Webhook（Bearer / HMAC 签名）、S3 兼容对象存储（原生 SigV4）、File（`--export-file-root` 沙箱，按分区微批单次 `fsync` 原子落盘）、OTLP/HTTP Logs 与可选独立插件 Kafka；零反射编码支持 `json`、`cloudevents`、`focus`（纯用量行，无任何单价字段）、`parquet`（独立插件）与防公式注入 `csv`。S3 与 File 的对象路径及 `WindowManifest` 对账回执路径由窗口与记录内容唯一确定，重试幂等覆盖。
- **出口安全**：SSRF 拨号校验、仅 HTTPS（可显式放行 HTTP）、请求头黑名单，详见 [deployment.md](deployment.md#安全模型)。

## 6. 后台循环：导出重试与 TTL 清理

每隔 `--gc-interval`（默认 `15m`）：

1. 以 `PartialObjectMetadata` 分页列出（每页 500）`window-closed=true` 的账本，利用 `exported` 与 `window-end` 标签在服务端筛选，避免加载完整对象；
2. 对未导出记录重试导出；
3. 保留期和导出保持在执行时**从父 `ResourceMeter` 读取**，修改策略对存量记录立即生效；父策略已删除时使用默认值（明细 `168h`、汇总 `720h`），且不再保持未导出记录。

## 7. 多租户与防篡改

- `ResourceMeter` 为 `Cluster` 作用域；账本就地创建在被计量资源所在的租户 Namespace 中，租户只需本 Namespace 的只读权限即可自助查账。账本不设置跨作用域 `OwnerReference`，调整或删除策略不会级联删除账本。
- 受保护 Namespace（`kube-system`、`kube-public`、`kube-node-lease`、`metering-system` 与 `POD_NAMESPACE`）始终不被计量。
- 多个未暂停策略在 Namespace 与资源类型上存在交集时，写入 `status.overlappingMeters`，设置 `OverlapDetected=True` 并发送 `OverlappingMeters` 事件。
- 双层防篡改：CRD CEL（`spec` 不可变、`status` 单调且封账后冻结）+ 默认开启的 `ValidatingAdmissionPolicy`（仅控制器 ServiceAccount 与豁免主体可写）。

## 8. 资源计量规则

| 资源 | 起算 | 计量量 |
|---|---|---|
| `Pod` | `startPolicy: Scheduled`（绑定节点）或 `Running`（容器启动） | 优先 KEP-753 `allocatedResources`，回退 `requests`（可选 `limits` 策略）；支持 KEP-2837 Pod 级资源、`overhead` 与 DRA `ResourceClaim` |
| `PersistentVolumeClaim` | `ClaimBound`（`WaitForFirstConsumer` 以实际绑定时刻为起点） | 优先 `status.capacity.storage`，回退 `spec.resources.requests.storage` |
| `VolumeSnapshot` | `status.readyToUse == true` | `status.restoreSize`（需安装快照 CRD 且开启 `rbac.features.snapshots`） |
| `Service` | `type: LoadBalancer` 且已分配 ingress | `service.k8s.io/loadbalancer: 1` |
| `Gateway` | `Programmed=True` 或已分配 `status.addresses` | `gateway.networking.k8s.io/gateway: 1`（需安装 Gateway API CRD 且开启 `rbac.features.gatewayApi`） |
| `Node` | 匹配 `nodeMetering.nodeSelector` 且带租户标签 | `status.allocatable`，记账到租户 Namespace |
| `ResourceQuota` | 存在 `status.hard` | `requests.*` 承诺容量（忽略 `pods`、`count/*`、`limits.*`） |

## 9. 可观测性

用量指标（`metering_usage_*_total`）在 Prometheus 抓取时由槽位的 `(当前配额, 水位线, 当前时间)` 惰性推算，无需等待封账即可获得秒级精度；另有封账、导出、队列、账本写入与调谐等自监控指标，完整列表见 [deployment.md](deployment.md#prometheus-指标)。

## 与其他系统的职责边界

| 系统 | 职责 |
|---|---|
| **Metering（本项目）** | 基于 `requests` 与生命周期产出确定性、防篡改、可导出、可汇总的租户级资源·秒账本 |
| **Prometheus / 监控栈** | 采集实际利用率，监控算子健康度与导出延迟 |
| **下游消费系统** | 消费导出流，或拉取 `window-closed=true` 的 `ResourceUsage` / `ResourceUsageSummary`，结合 `namespace`、`workloadRef` 与 `dimensions` 自行处理 |
