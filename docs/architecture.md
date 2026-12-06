# 架构设计

`Metering`（`scclabs/metering`）提供以 **Kubernetes Namespace 为租户基础**、面向**通用 Workload** 的计算与存储请求量（`requests`）计量能力，将确定性、不可篡改的计量数据输出给租户用户与平台计费系统（本项目本身不参与定价与金额计算）。

## 整体数据流

```text
ResourceMeter (Cluster 级计量策略)
    │ 筛选目标租户 Namespace、定义 UTC 窗口与声明式标签提取规则
    ▼
ResourceMeterReconciler (Watch Pod/PVC 事件 + 周期推进)
    ├─ 提取有效配额 (KEP-753 AllocatedResources/Requests & PVC Bound Capacity)
    ├─ 递归解析 ownerReferences 定位顶层 Workload (原生/开源/自定义 CRD)
    ├─ 提取 Namespace / Pod / PVC / Node 客观元数据至 dimensions
    └─ 按对齐 UTC 时间桶执行水位线增量积分
    ▼
ResourceUsage (就地落盘至各租户自身 Namespace)  +  Prometheus Counter (/metrics)
    ├─ 租户用户：基于本 Namespace RBAC 自助查询应用与实例级用量明细
    ├─ 平台计费系统：按 window-closed=true & window-start 标签增量拉取对账
    └─ ResourceUsageReconciler：按 windowEnd + retentionPeriod 定时自动 GC
```

## 核心设计要点

### 1. 多租户模型：Cluster 策略 + Namespace 就地账本

- **`ResourceMeter`（`Cluster` 作用域）**：由平台管理员统一配置需要纳入计量的租户命名空间（默认自动排除 `kube-system`、`kube-public`、`kube-node-lease`、`metering-system`）、窗口粒度（默认 `1h`）与保留期（默认 `168h`）。
- **`ResourceUsage`（`Namespaced` 作用域）**：严格创建在被计量 Pod / PVC 所在的租户 `Namespace` 内：
  - 租户拥有自身 Namespace 只读权限即可查看全部计量结果；
  - 避免全集群账单集中写入单一 Namespace 引发 etcd 热点或同名冲突；
  - 不绑定跨作用域级联删除 `OwnerReference`，防止策略变更误删未结算账单。

### 2. 面向任意通用 Workload 的 `ownerReferences` 溯源

`WorkloadResolver` 通过 `metadata.ownerReferences`（优先 `controller: true`）结合 `metav1.PartialObjectMetadata` 并发缓存向上递归解析（最多 5 层）：

- **原生负载**：`Pod → ReplicaSet → Deployment`、`Pod → Job → CronJob`、`Pod → StatefulSet / DaemonSet`；
- **开源负载**：`Pod → PyTorchJob`、`Pod → RayCluster`、`Pod → VolcanoJob`、`Pod → SparkApplication`、`Pod → LeaderWorkerSet`；
- **多层自定义 Operator**：如 `Pod → ReplicaSet → Deployment → InferenceService`，即便顶层自定义 CRD 未额外授予 RBAC 读权限，也能从下层对象的 `ownerReferences` 准确拿到顶层 CR 的 `apiVersion`、`kind`、`name` 与 `uid`。

### 3. 精准生命周期与水位线增量积分

- **排除排队未分配时间**：未绑定节点的 `Pending` Pod（`spec.nodeName == ""`）与未绑定的 `Pending` PVC（如 `WaitForFirstConsumer`）不产生计量记录。
- **轻量级事件过滤与删除快照缓存**：
  - 通过 `controller-runtime` `cache.Options` 裁剪 `managedFields`、`last-applied-configuration` 以及 Pod/PVC/Node/Namespace 中与计量无关的重型字段（如容器环境变量、卷定义、`node.status.images` 等），显著降低 Informer 内存占用。
  - Pod/PVC 仅在 `NodeName`、`Phase`、`DeletionTimestamp`、有效请求配额或容量变化及删除事件时入队；`DeleteEvent` 捕获轻量快照完成即时封账。
  - 利用 `FieldIndexer` 仅索引未封账 `ResourceUsage` 窗口并结合有界已封账水位线缓存，将周期全量巡检对历史窗口的扫描开销降至 O(活跃资源)。
- **水位线分段积分**：在 `status.activeRange.lastSampleTime` 记录上次积分水位线；当窗口内发生 KEP-753 原地扩缩容（`status.containerStatuses[].allocatedResources` 变化）或 PVC 在线扩容（`status.capacity.storage` 变化）时，先按旧配额结算前半段 `Δt`，再切换新配额累计后半段，保证变配前后零误差。
- **无损整数单位**：统一以 `cpuMilliCoreSeconds`、`memoryByteSeconds`、`ephemeralStorageByteSeconds`、`storageByteSeconds` 与通用字典 `extendedSeconds: map[string]int64` 存储，消除浮点与整除截断。

## 与监控及计费系统的职责边界

| 系统 | 核心职责 |
|---|---|
| **Metering（本项目）** | 基于 `requests` 与资源生命周期产出确定性、防重算的租户级资源·秒计量账本 |
| **Prometheus / 监控栈** | 采集容器实际瞬时 CPU/GPU/内存利用率，辅助用户结合申请量优化资源使用率 |
| **平台计费系统** | 拉取 `window-closed=true` 的计量切片，结合 `namespace`、`workloadRef` 与 `dimensions` 匹配单价出账 |
