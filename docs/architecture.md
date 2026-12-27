# 架构设计

`Metering`（`scclabs/metering`）以 **Kubernetes Namespace 为租户边界**，面向**通用 Workload**，基于请求配额（`requests`）与资源生命周期产出确定性、无损、防篡改的资源·秒计量账本。本项目**只计量、不计费**：不包含任何单价、货币或金额逻辑，外部系统所需的关联元数据统一通过 `spec.dimensions` 输出。

## 整体数据流

```text
ResourceMeter（Cluster 级策略：选择器、UTC 窗口、PodPolicy、NodeMetering、维度、ledgerMode、Export、Rollup）
    │
    ▼
Informer（最小 Scheme + 白名单投影缓存 + 字段级 Watch Predicate）
    │  Pod / PVC / Service / Node / ResourceQuota / VolumeSnapshot / Gateway / Namespace
    │  事件 → 零分配分片过滤 fnv1a64(ns) % S == i → 有界 Worker 队列（--workers）
    ▼
32 分桶内存计量引擎（每个 ResourceMeter 一个分桶 Dense-Swap 槽位引擎）
    ├─ 先判活跃再溯源（KEP-753 / KEP-2837 / Overhead / DRA / PVC Bound / Snapshot / LB / Gateway / Node / Quota）
    ├─ 同 Namespace ownerReferences 递归溯源根 Workload（singleflight + 双代缓存）+ 声明式维度
    ├─ 分段常量积分：配额 × 秒（整数秒网格，全路径饱和算术）
    └─ 封账触发：UTC 边界定时器 / 资源删除或终止 / Namespace Terminating / 策略暂停
    │
    ▼ 非破坏性待落盘封账队列（pendingSeals，写盘全部成功才推进 settledWindowEnd）
    ├─ PerResourceOnSeal → ResourceUsage（先 status 后 window-closed 标签）
    ├─ SummaryOnly       → ResourceUsageSummary（Namespace + 分组 + 汇总窗口，sealedThrough 幂等）
    └─ StreamOnly        → 不落盘
    │
    ├─▶ 按 Sink 隔离并发导出管道 + 指数退避（Retry-After）+ 两阶段 Peek/Ack 溢出 WAL
    │     → Webhook / S3（SigV4 / WebIdentity STS）/ File（os.Root）/ OTLP / Kafka
    ├─▶ Prometheus /metrics（抓取时逐桶读锁惰性推算，按脱敏键饱和聚合）
    └─▶ 后台循环（--gc-interval）：服务端窄查询导出重试 + 并行 TTL 清理（PartialObjectMetadata）
```

## 1. 32 分桶事件驱动积分引擎

- **零中途写入**：窗口内的用量只存在于内存槽位中，窗口内对 etcd 的写入为零。资源的有效配额在两次事件之间恒定，因此用量 = Σ(配额 × 区间秒数)，积分只在事件发生和窗口边界时计算，不需要周期轮询。
- **32 分桶 Dense-Swap 槽位引擎**：每个 `ResourceMeter` 内部按 `UIDKey[0] & 31` 切分为 32 个独立读写锁子桶，消除多 Worker `Observe` 与 Prometheus 抓取间的全局单锁竞争；每桶采用紧凑连续活跃区与 $O(1)$ 尾部交换释放（swap-remove），闲时自动缩容并按引用计数回收空 Namespace 名称池；88 字节无指针 `slot`（`noscan`）配紧凑 48 字节 `slotMeta`（内联短 UID 免 SHA-256），消除高水位空洞扫描与长期内存泄漏。
- **多段累积与已完成 UID 去重**：窗口内发生配额变化（KEP-753 原地扩缩容、PVC 扩容、LoadBalancer 变更、资源不再匹配选择器等）时，先按旧配额结算前一段，再以新配额开始新的一段。仅 `PerResourceOnSeal` 模式下存在多段累积的槽位会以未封账（`windowClosed=false`）`ResourceUsage` 检查点落盘。引擎同步维护双代已完成 UID 集合并随 `settledWindowEnd` 推进 `floor`，彻底阻断已终止资源因后续 Update/Delete/resync 引发的重复计费。
- **全路径饱和算术**：请求配额累加、峰值统计与资源·秒积分全程采用饱和算术，溢出时钳制在 `int64` 最大值并递增 `metering_usage_saturated_total`，绝不回绕为负数。

## 2. 窗口封账与非破坏性落盘

窗口按 `spec.windowDuration`（整秒且整除 `24h`）对齐 UTC 零点。以下任一情况触发封账：

| 触发 | 行为 |
|---|---|
| UTC 窗口边界 | 定时器对所有活跃槽位批量封账（`metering_engine_seal_duration_seconds`），并在下一个窗口继续计量 |
| 资源删除 / 终止 | Informer `DeleteEvent` 或终止状态（Pod 完成/失败、PVC 解绑等）立即封账，Condition 原因为 `ResourceTerminated`；**不向业务 Pod/PVC 注入 Finalizer** |
| Namespace `Terminating` | `SealNamespace` 按 `nsID` 索引仅扫描目标 Namespace 槽位立即封账并入队导出，发送事件 `NamespaceFlushed` |
| 策略暂停（`spec.paused`） | 以暂停时刻封账全部未封账窗口，恢复前不再累计 |

封账记录先写入 `meterState.pendingSeals` 队列再逐条落盘（写 `ResourceUsage` 时严格先提交 `status.windowClosed=true` 再补打 `window-closed=true` 标签，并利用 `Persisted` 标志避免冗余 409 `Create`），任意条目遇 429/网络超时均保留待重试，仅当 `pendingSeals` 排空才推进 `settledWindowEnd` 与发送窗口回执，确保永不丢窗。

## 3. 重启恢复与水平分片

- **分片检查点恢复**：启动时按 `shard=<i>` 服务端标签筛选未封账检查点（过滤 `WindowEnd <= settled` 的陈旧检查点并并行 `Get` 完整内容），恢复后对存活对象按 `max(资源起点, 本分片 settledWindowEnd)` 接续积分，绝不回补历史窗口。
- **优雅停机**：感知选主的 Runnable 在**释放租约之前**依次执行检查点刷写（12s）、导出队列排空并将未完成项落盘至溢出 WAL（10s），随后释放全部 Sink 引用并优雅退出（默认 `terminationGracePeriodSeconds: 45`）。
- **水平分片与无冲突水位线**：`--shard-total=S`、`--shard-index=i`（`-1` 从 `POD_NAME` 的 StatefulSet 序号解析）。默认按零分配 FNV-1a `fnv1a64(ns) % S == i` 归属 Namespace，`Node` 按 `tenantNamespaceLabel` 归属；对 `--subshard-namespaces` 指定的超大租户按 `fnv1a64(ns/kind/name) % S == i` 对象级打散。每个分片使用独立租约 `metering.scclabs.dev-shard-<i>` 存储高频 `settledWindowEnd` 注解以消除多分片更新 `ResourceMeter.status` 的 409 冲突；缩容后的孤立高分片账本由 `shard=0` 自动接管清理。

## 4. 缓存裁剪、Watch 过滤与 API 负载

- **最小 Scheme 与白名单投影**：Manager 仅注册 `corev1`、`coordinationv1`、`eventsv1` 与 `meteringv1alpha1`；启动期执行一次统一可选 CRD 探测（`VolumeSnapshot`/`Gateway`）。Pod、PVC、Node、Namespace 等 Informer 在 Transform 阶段裁剪非白名单字段与非本分片对象，且通过字段级 Watch Predicate 忽略 Node 心跳、`ResourceQuota.status.used` 抖动等无关更新。
- **先判活跃再溯源**：Pending Pod/PVC 与非 LoadBalancer Service 在生命周期判定不活跃后立即短路，跳过 `WorkloadResolver` 与 PV/DRA API 查询；已跟踪 PVC 跳过重复 PV 查询。
- **禁用账本缓存与 `singleflight` 溯源**：`ResourceUsage`、`ResourceUsageSummary` 与 `Secret` 不建立 Informer 缓存。`WorkloadResolver` 沿同 Namespace `ownerReferences` 以 `PartialObjectMetadata` 递归溯源至根负载（接入 `singleflight` 去重并发 miss、双代 TTL 缓存与 UID 失配负缓存，拒绝跨 Namespace/集群级属主对象）。

## 5. 并发导出管道与溢出 WAL

- **按 Sink 隔离并发导出**：封账记录进入有界队列后，按 `(meter, sink)` 独立并发发送与指数退避（感知 HTTP `Retry-After`），单个慢或不可达 Sink 绝不阻塞同集群其他健康 Sink；Sink 生命周期由原子引用计数（`sinkSet`）管理，在途导出完成后才安全关闭。
- **两阶段溢出 WAL**：配置 `--export-spill-dir` 与 `--export-spill-max-bytes` 后，队列溢出、瞬态失败或停机排空记录均以锁外流式编码落盘至 `os.Root` 沙箱，支持持久化 PVC，并以 `PeekOldest`/`Ack` 两阶段确认与持久化 `Done` 状态确保崩溃不丢数、多 Sink 不重复投递。
- **零反射流式 Sink 与格式**：纯标准库 `pkg/exporter` 与独立 `pkg/exporter/sinks`、`parquet`、`kafka` 模块支持 Webhook（Bearer / 时间戳绑定 HMAC）、S3（原生 SigV4 + 无 SDK `AssumeRoleWithWebIdentity` STS）、File（`os.Root` 沙箱流式落盘）、OTLP/HTTP Logs（零反射富属性 + 4 MiB 分块）与 Kafka；支持 `json`、`cloudevents`、`focus`、`parquet` 与统一 18 列无损防注入 `csv`；`ManifestAccumulator` 以 $O(1)$ 顺序无关流式聚合生成窗口对账回执。
- **出口安全**：全网络 Sink 均支持 `caSecretRef` / `tlsSecretRef`、30s 动态凭据解析、SSRF 拨号校验、强制 TLS 与三端一致请求头黑名单，详见 [deployment.md](deployment.md#安全模型)。

## 6. 后台循环：分片元数据扫描、导出重试与并行 TTL 清理

每隔 `--gc-interval`（默认 `15m`）：

1. 按分片分页拉取 `PartialObjectMetadata`（每页 500，多 shard 时服务端过滤 `shard=<i>`），客户端依据 `window-closed`、`exported`、`window-end` 标签快路径跳过活跃期记录（零全量 `Get`）；
2. 对未导出记录逐 Sink 补发重试、对撕裂状态/标签自动修复并封闭过期未封账检查点或到期汇总；对到期账本按父 `ResourceMeter` 实时保留期与导出保持策略并发删除（超过 63 字符重名标签回退 `reader.Get` 精确校验 `spec.meterRef`）；
3. `shard=0` 额外接管分片缩容后的孤立高分片账本清理，并在存量历史 `!shard` 记录全部清空前持续扫描兼容。

## 7. 多租户与防篡改

- `ResourceMeter` 为 `Cluster` 作用域；账本就地创建在被计量资源所在的租户 Namespace 中，租户只需本 Namespace 的只读权限即可自助查账。账本不设置跨作用域 `OwnerReference`，调整或删除策略不会级联删除账本。
- 受保护 Namespace（`kube-system`、`kube-public`、`kube-node-lease`、`metering-system` 与 `POD_NAMESPACE`）始终不被计量。
- 多个未暂停策略在 Namespace 与资源类型上存在交集时，写入 `status.overlappingMeters`，设置 `OverlapDetected=True` 并发送 `OverlappingMeters` 事件。
- 双层防篡改：CRD CEL（`spec` 不可变、`status` 单调且封账后全字段冻结）+ 默认开启的两条 `ValidatingAdmissionPolicy`（保护账本不可篡改 + 禁止 kubelet 篡改 Node 租户归属标签）。

## 8. 资源计量规则

| 资源 | 起算 | 计量量 |
|---|---|---|
| `Pod` | `startPolicy: Scheduled`（绑定节点）或 `Running`（容器启动） | 优先 KEP-753 `allocatedResources`，回退 `requests`（可选 `limits` 策略）；支持 KEP-2837 Pod 级资源、`overhead` 与 DRA `ResourceClaim` |
| `PersistentVolumeClaim` | `ClaimBound`（`WaitForFirstConsumer` 以实际绑定时刻为起点） | 优先 `status.capacity.storage`，回退 `spec.resources.requests.storage` |
| `VolumeSnapshot` | `status.readyToUse == true`（`FirstSeen` 精确起算不回补上传耗时） | `status.restoreSize`（需安装快照 CRD 且开启 `rbac.features.snapshots`） |
| `Service` | `type: LoadBalancer` 且已分配 ingress（`FirstSeen` 精确起算） | `service.k8s.io/loadbalancer: 1` |
| `Gateway` | `Programmed=True` 或已分配 `status.addresses`（`FirstSeen` 精确起算） | `gateway.networking.k8s.io/gateway: 1`（需安装 Gateway API CRD 且开启 `rbac.features.gatewayApi`） |
| `Node` | 匹配 `nodeMetering.nodeSelector` 且带租户标签 | `status.allocatable`，记账到租户 Namespace |
| `ResourceQuota` | 存在 `status.hard` | `requests.*` 承诺容量（忽略 `pods`、`count/*`、`limits.*`） |

## 9. 可观测性

用量指标（`metering_usage_*_total`）在 Prometheus 抓取时由 32 分桶引擎逐桶读锁惰性推算并按脱敏键饱和聚合，无需等待封账即可获得秒级精度且无重复标签 500 风险；另有封账、导出、队列、溢出 WAL、分片槽位/偏斜/延迟、对账回执与基数溢出等自监控指标，完整列表见 [deployment.md](deployment.md#prometheus-指标)。

## 与其他系统的职责边界

| 系统 | 职责 |
|---|---|
| **Metering（本项目）** | 基于 `requests` 与生命周期产出确定性、防篡改、可导出、可汇总的租户级资源·秒账本 |
| **Prometheus / 监控栈** | 采集实际利用率，监控算子健康度、分片滞后与导出延迟 |
| **下游消费系统** | 消费导出流，或拉取 `window-closed=true` 的 `ResourceUsage` / `ResourceUsageSummary`，结合 `namespace`、`workloadRef` 与 `dimensions` 自行处理 |
