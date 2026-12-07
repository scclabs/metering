# 架构设计

`Metering`（`scclabs/metering`）提供以 **Kubernetes Namespace 为租户基础**、面向**通用 Workload** 的确定性资源计量能力，基于请求配额（`requests`）与资源生命周期产出不可篡改、可导出、可汇总的资源·秒计量账本（本项目自身严格不参与定价与金额计算）。

## 整体数据流

```text
ResourceMeter (Cluster 级计量策略，支持 paused 与多策略 OverlapDetected 检测)
    │ 筛选租户 Namespace、定义 UTC 窗口、PodPolicy、NodeMetering、维度规则、Export Sinks 与 Rollup
    ▼
ResourceMeterReconciler (Watch Pod/PVC/Service/Node/ResourceQuota/VolumeSnapshot/Namespace + 周期推进)
    ├─ 提取有效配额 (KEP-753 AllocatedResources / KEP-2837 Pod Resources / Overhead / DRA / PVC Bound / Snapshot / LB / Node / Quota)
    ├─ 递归解析 ownerReferences 定位顶层 Workload (WorkloadResolver + Forbidden 限流事件)
    ├─ 提取 9 层声明式元数据至 dimensions (Label/Annotation/Builtin/Extra + KeyAliases)
    ├─ 按对齐 UTC 时间桶执行水位线增量积分；停机前 FlushPendingDeleted 刷盘缓存删除快照
    └─ Namespace 进入 Terminating 时立即刷盘封账、推送外部 Sink 并可选归档至 archiveNamespace
    ▼
ResourceUsage (就地落盘至租户 Namespace；CRD CEL + 可选 ValidatingAdmissionPolicy 防篡改)
    ├─ Prometheus (/metrics)：metering_tenant_resource_usage_total 与 10 项算子自监控指标
    ├─ ResourceUsageReconciler：
    │     ├─ 已封账且 ExportRequired=true → 导出至 Webhook / S3 (SigV4) / File (JSON / CloudEvents / FOCUS)
    │     └─ TTL GC：windowEnd + retentionPeriod 到期清理（若需导出且未完成，阻塞至多 + exportMaxHoldPeriod）
    └─ ResourceUsageSummaryReconciler (当 rollup.enabled=true)：
          ├─ 按 rollup.windowDuration 与 groupBy 聚合已封账 ResourceUsage → ResourceUsageSummary
          ├─ 可选 compactSourceAfterRollup 安全压缩源明细（仅清理已封账且已导出/无需导出的记录）
          └─ 可选汇总导出 (includeSummaries) 与汇总 TTL GC
```

## 核心设计要点

### 1. 多租户模型、`Terminating` 刷盘归档与防篡改保护

- **`ResourceMeter`（`Cluster` 作用域）**：由平台管理员统一配置纳入计量的租户命名空间（默认自动排除 `kube-system`、`kube-public`、`kube-node-lease`、`metering-system`）、窗口粒度（默认 `1h`）与保留期（默认 `168h`）。
  - 支持 `spec.paused: true` 临时暂停周期调谐与扫描（保留存量记录，Condition 置为 `Paused=True`、`Ready=False`）。
  - 内置多策略重叠检测（`detectOverlappingMeters`）：对比所有未暂停策略命中的 Namespace 与启用的 `resourceTypes`，一旦发现交集即写入 `status.overlappingMeters`、设置 `OverlapDetected=True` Condition 并触发 `Warning` 事件 `OverlappingMeters`。
- **`ResourceUsage` 与 `ResourceUsageSummary`（`Namespaced` 作用域）**：严格创建在被计量资源所在的租户 `Namespace` 内（集群级 `Node` 在启用 `Node` 计量时按标签归属到指定租户 `Namespace`）：
  - 租户拥有自身 Namespace 只读权限即可自助查账，避免全集群账单集中写入单一 Namespace 引发 etcd 热点或命名冲突；
  - 不绑定跨作用域级联删除 `OwnerReference`，防止调整策略误删未结算账单。
- **Namespace `Terminating` 立即刷盘与 `archiveNamespace` 归档**：
  - 当命中策略的租户 Namespace 进入 `Terminating` 状态时（由 Namespace 事件监听与周期巡检双重保障），`flushTerminatingNamespace` 立即结算并封账所有未关闭窗口（若处于删除中的 Namespace 拒绝写入并返回 `Forbidden`/`NotFound`，控制器在内存中合成已封账快照）。
  - 全部已封账（及未导出）记录会**立即推送**至 `spec.export` 配置的外部 Sink；若配置了 `spec.archiveNamespace`（且不同于源 Namespace），算子会同步在归档命名空间创建/更新已封账副本，并在 `spec.sourceNamespace` 与 `metering.scclabs.dev/source-namespace` 标签中保留源租户命名空间标识，确保租户 Namespace 彻底删除后仍保留可追溯账本。
- **双层防篡改机制（CRD CEL + `ValidatingAdmissionPolicy`）**：
  - **CRD CEL 校验**：`ResourceMeter.spec.windowDuration` 设置后不可变（通过语义 `duration(...)` 比较兼容 `"1h"` 与 `"1h0m0s"`）；`ResourceUsage` 与 `ResourceUsageSummary` 核心窗口与身份字段不可变、`windowEnd > windowStart`，且在**根对象级**强制约束 `status.windowClosed` 一旦置为 `true` 绝不允许回退为 `false`（即使请求省略 `status` 字段也会触发校验）。
  - **`ValidatingAdmissionPolicy`（Kubernetes 1.30+）**：通过 Helm `admissionPolicy.enabled=true` 可部署准入策略，仅放行控制器 `ServiceAccount`、`exemptUsers` 及 `exemptGroups`（默认 `system:masters`）对 `resourceusages`、`resourceusages/status`、`resourceusagesummaries` 与 `resourceusagesummaries/status` 执行 `CREATE`/`UPDATE`/`DELETE`，阻断租户用户篡改或提前删账。

### 2. 通用 Workload 溯源与 9 层元数据维度

- **`WorkloadResolver` 溯源**：通过 `metadata.ownerReferences`（优先 `controller: true`）结合 `metav1.PartialObjectMetadata` 有界分代缓存向上递归解析最多 5 层（内建跨命名空间与 UID 欺骗校验），覆盖原生控制器（`Deployment`、`StatefulSet`、`CronJob`）、开源算力框架（`PyTorchJob`、`RayCluster`、`VolcanoJob`、`SparkApplication`、`LeaderWorkerSet`）及多层自定义 Operator（如 `InferenceService`）。
  - `ResolveWithMetadata` 同步收集根工作负载的 Labels 与精简 Annotations；若遍历遇到无 RBAC 读权限的父自定义 CRD（`Forbidden`），会安全终止于当前可访问节点，并触发 10 分钟限流 `Warning` 事件 `OwnerResolutionForbidden`。
- **9 层声明式维度提取（`ExtractDimensions`）**：按从低到高覆盖优先级汇总至 `status.dimensions`（上限 64 个键）：
  1. `namespaceLabels` → 2. `namespaceAnnotations` → 3. `workloadLabels` → 4. `workloadAnnotations` → 5. `nodeLabels` → 6. `resourceLabels` → 7. `resourceAnnotations` → 8. `builtinFields`（支持 `priorityClassName`、`runtimeClassName`、`qosClass`、`nodeName`） → 9. 资源固有扩展属性（PVC `storageClassName`/`volumeMode`、LoadBalancer Service `loadBalancerClass`、VolumeSnapshot `volumeSnapshotClassName`）。
  最后统一应用 `spec.dimensions.keyAliases` 键重命名映射。

### 3. 精准生命周期、PodPolicy、`WaitForFirstConsumer` 修正与 6 类计量资源

- **可配置 `Pod` 计量策略（`spec.podPolicy`）**：
  - **`startPolicy`**：支持 `Scheduled`（默认，调度绑定节点或 `PodScheduled=True` 后开始计量，排除 Pending 排队时间）与 `Running`（待容器实际启动后开始计量，按普通容器及 sidecar InitContainer 的最早 `StartedAt` → `PodReady` → `Status.StartTime` 顺序确定起点）。
  - **`resourcePolicy`**：支持 `Requests`（默认，优先读取 KEP-753 `status.containerStatuses[].allocatedResources` 回退 `requests`）、`RequestsOrLimits`（未声明 request 时回退 `limits`）以及 `MaxRequestsLimits`（逐资源取 `max(requests, limits)`）。
  - **KEP-2837 Pod 级资源**：完整支持 `pod.Spec.Resources`，按 `max(podLevel, max(regular + sidecars, maxInit))` 计算 Pod 调度预留。
  - **Pod Overhead（`includeOverhead`）**：启用后将 `pod.Spec.Overhead` 累加到 Pod 有效资源配额中。
  - **DRA 动态资源分配（`includeDRA`，默认 `true`）**：通过 `APIReader` 直接读取 Pod 关联的 `resource.k8s.io/v1`（回退 `v1beta1`）`ResourceClaim`（自动解析 `status.allocation.devices.results` 或 `spec.devices.requests`），按 `dra.resource.k8s.io/<deviceClassName>` 计入 `extendedSeconds`。
- **`WaitForFirstConsumer` PVC 绑定时间修正**：
  - 未绑定（`Pending` 且无 `VolumeName`/容量）的 PVC 不会触发计量。
  - 针对采用延迟绑定（`WaitForFirstConsumer`）的 PVC（其 `CreationTimestamp` 早于实际挂载绑定时刻），算子通过 `PVCPredicate`/`pvcEventHandler` 捕获 `Pending → ClaimBound` 状态转换时间，并查询关联 `PV.CreationTimestamp`，通过 `ResolvePVCBoundStart` 选定有效绑定起点后传入 `PVCLifecycleWithBoundTime`，彻底避免将等待 Pod 调度的 Pending 时长错误回溯计费。
- **4 类新增 Opt-in 资源类型**（`selector.resourceTypes` 默认仅包含 `["Pod", "PersistentVolumeClaim"]`，按需显式启用）：
  - **`VolumeSnapshot`**：控制器启动时通过 Discovery API 自动探测集群是否安装 `snapshot.storage.k8s.io/v1` `VolumeSnapshot` CRD（缺失时不开启 Watch 且不报错）；仅在 `status.readyToUse == true` 时对 `status.restoreSize` 计量并累计至 `status.usage.snapshotStorageByteSeconds`。
  - **`Service`（LoadBalancer）**：仅针对 `spec.type == LoadBalancer` 且已分配 `status.loadBalancer.ingress` 的服务，按 `service.k8s.io/loadbalancer: 1` 计量，起始时间由 Ingress 就绪与创建时间戳共同约束（`ServiceLifecycle`）。
  - **`Node`**：支持 `nodeMetering.nodeSelector` 筛选节点池，并通过 `nodeMetering.tenantNamespaceLabel`（默认 `metering.scclabs.dev/tenant-namespace`）将节点 `status.allocatable` 归属并在对应租户 `Namespace` 中记账。
  - **`ResourceQuota`**：基于 `status.hard`（回退 `spec.hard`）计量命名空间配额承诺容量，规范化 `requests.*` 键名并忽略 `pods`、`count/*` 与 `limits.*`。

### 4. 轻量级缓存、水位线积分与优雅停机刷盘

- **Informer 内存瘦身**：`cache.Options` 对 Pod、PVC、Node、Namespace、Service、ResourceQuota 均配置专用精简变换（裁剪 `managedFields`、CNI/超大注解、容器 env/volume、`node.status.images` 等），结合 `compactAnnotations`（单值 ≤ 1024B、最多 32 键），大幅降低大规模集群内存 RSS。
- **水位线分段积分**：以 `status.activeRange.lastSampleTime` 作为水位线；窗口内发生 KEP-753 原地扩缩容或 PVC 在线扩容时，先按旧配额结算前半段 `Δt`，再切换新配额累计后半段，保证变配前后无损精确。
- **非静默缓冲淘汰与优雅关闭**：`DeleteEvent` 使用有界并发缓冲暂存轻量快照；发生容量或 TTL（10 分钟）淘汰时，立即记录 `Warning` 日志、递增 `metering_deleted_buffer_evictions_total` 并发送 `SnapshotBufferEvicted` 事件。控制器进程收到终止信号退出 `mgr.Start(...)` 后，`cmd/main.go` 会使用独立的 `15s` 超时上下文调用 `FlushPendingDeleted`，确保内存中所有未处理删除快照在容器退出前完成最终封账。

### 5. 外部导出管道与导出确认保留（TTL Hold）

- **三类 Export Sink**（在 `ResourceMeter.spec.export` 中配置，可同时开启多个）：
  - **Webhook (`webhook`)**：HTTP/HTTPS POST 推送，支持自定义静态 Headers、引用 Secret 中的 `bearerToken`/`token` 以及使用 `hmacSecret` 自动生成 `X-Metering-Signature: sha256=<hex>` 签名，支持 `timeout` 与 `insecureSkipVerify`。
  - **S3 兼容对象存储 (`s3`)**：零第三方 SDK 依赖的纯原生 AWS SigV4 签名 PUT 上传，按 `<cluster>/<YYYY/MM/DD/HH>/` 分区写入 `.jsonl`，支持自定义 `endpoint`、`usePathStyle`（适配 MinIO / Ceph RGW）以及引用 Secret 的 `accessKeyId` / `secretAccessKey` / `sessionToken`。
  - **本地文件 (`file`)**：按 `YYYYMMDDHH` UTC 小时分目录原子写入 `.jsonl`（临时文件 `fsync` + `rename`），内建路径穿越防护校验。
- **三种纯用量序列化格式**（均不含价格与货币字段）：
  - `json`：规范化 `ExportRecord` JSON / JSONL；
  - `cloudevents`：CloudEvents v1.0 JSON 信封（事件类型 `dev.scclabs.metering.usage.v1` / `dev.scclabs.metering.summary.v1`）；
  - `focus`：遵循 FinOps FOCUS 语义的纯用量行（包含 `ChargePeriodStart/End`、`ResourceId/Name/Type`、`SubAccountId/Name`、`ConsumedQuantity` 与 `Core-Hours`/`GiB-Hours`/`Unit-Hours` 单位、`Tags` 及 `x_*` 扩展属性，零单价字段）。
- **导出确认与 TTL Hold**：当配置任一 Sink 时，`exportRequired` 默认为 `true`。`ResourceUsageReconciler`（及开启 `includeSummaries` 时的 `ResourceUsageSummaryReconciler`）在窗口封账后异步导出，成功则置位 `status.exported = true`、`exportedAt` 与 `metering.scclabs.dev/exported="true"`；失败则递增 `exportAttempts`、记录 `lastExportError`、触发 `ExportFailed` 事件并以 `min(10s * 2^(attempts-1), 5m)` 指数退避重试。TTL 清理在 `windowEnd + retentionPeriod` 到期时若检测到 `exportRequired && !exported`，将自动阻塞删除并最多再保留 `exportMaxHoldPeriod`（默认 `24h`）。

### 6. Rollup 周期汇总（`ResourceUsageSummary`）

- 当 `ResourceMeter.spec.rollup.enabled: true` 时，`ResourceUsageSummaryReconciler` 监听 `ResourceMeter` 及已封账 `ResourceUsage` 变更，按 `rollup.windowDuration`（默认 `24h`）对齐的 UTC 桶，依照 `groupBy`（`Namespace`、`Workload`、`ResourceKind`，默认 `["Workload"]`）与 `dimensionKeys` 对同桶内已封账 `ResourceUsage` 执行确定性哈希分组（`SummaryRecordName`）与幂等全量重算求和，生成或更新 `ResourceUsageSummary`。
- 只有当墙钟时间越过汇总桶结束边界（`now >= bucketEnd`）且同桶内已不存在未封账源 `ResourceUsage` 窗口时，才将汇总记录封账（`status.windowClosed = true`）。
- 启用 `compactSourceAfterRollup: true` 时，仅当目标汇总已封账（且在需要导出时已确认 `exported=true`），才对已满足 `!src.Spec.ExportRequired || src.Status.Exported` 的源 `ResourceUsage` 执行自动压缩删除，兼顾高密度明细追踪与长周期（默认 `720h`）低基数账单留存。

### 7. 自监控与可观测性

- 除租户用量指标 `metering_tenant_resource_usage_total`（受 10,000 工作负载基数上限与 32 扩展资源键上限保护，超限聚入 `_overflow` / `extended_overflow`）外，算子还暴露 `open_windows`、`windows_sealed_total`、`records_expired_total`、`tracked_resources`、`deleted_buffer_evictions_total`、`metric_cardinality_overflow_total`、`reconcile_duration_seconds`、`export_total`、`export_duration_seconds` 与 `rollup_summaries_total` 等全链路自监控指标（详见 [docs/deployment.md](deployment.md)），并可通过 Helm 一键安装 `PrometheusRule` 告警规则与 Grafana Dashboard。

## 与监控及计费系统的职责边界

| 系统 | 核心职责 |
|---|---|
| **Metering（本项目）** | 基于 `requests` 与资源生命周期产出确定性、防篡改、可导出/可汇总的租户级资源·秒计量账本 |
| **Prometheus / 监控栈** | 采集容器实际瞬时 CPU/GPU/内存利用率，同时监控算子自身健康度与导出延迟 |
| **外部计费 / FinOps 平台** | 消费 Webhook/S3/File 导出流或拉取 `window-closed=true` 的 `ResourceUsage` / `ResourceUsageSummary`，结合 `namespace`、`workloadRef` 与 `dimensions` 匹配单价出账 |
