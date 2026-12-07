# CRD 与 API 参考

API Group 为 `metering.scclabs.dev/v1alpha1`，包含 `ResourceMeter`（Cluster 作用域计量策略）、`ResourceUsage`（Namespaced 作用域资源明细账本）与 `ResourceUsageSummary`（Namespaced 作用域周期汇总账本）。

## 1. ResourceMeter（Cluster 作用域，简称 `rmeter`）

### 示例配置

```yaml
apiVersion: metering.scclabs.dev/v1alpha1
kind: ResourceMeter
metadata:
  name: cluster-default
spec:
  paused: false
  archiveNamespace: metering-archive
  selector:
    excludeNamespaces:
      - kube-system
      - kube-public
      - kube-node-lease
      - metering-system
    resourceTypes:
      - Pod
      - PersistentVolumeClaim
      - VolumeSnapshot
      - Service
      - Node
      - ResourceQuota
  windowDuration: 1h
  collectionInterval: 1m
  retentionPeriod: 168h
  podPolicy:
    startPolicy: Scheduled
    resourcePolicy: Requests
    includeOverhead: true
    includeDRA: true
  nodeMetering:
    tenantNamespaceLabel: metering.scclabs.dev/tenant-namespace
  dimensions:
    namespaceLabels:
      - team
      - cost-center
    workloadLabels:
      - app.kubernetes.io/part-of
    resourceLabels:
      - tier
    nodeLabels:
      - node.kubernetes.io/instance-type
      - nvidia.com/gpu.product
    builtinFields:
      - priorityClassName
      - runtimeClassName
      - qosClass
      - nodeName
    keyAliases:
      cost-center: costCenter
  export:
    requireExportBeforeDelete: true
    exportMaxHoldPeriod: 24h
    includeSummaries: true
    webhook:
      url: https://billing.example.com/metering/ingest
      format: cloudevents
      secretRef:
        name: metering-webhook-secret
  rollup:
    enabled: true
    windowDuration: 24h
    groupBy:
      - Workload
      - ResourceKind
    dimensionKeys:
      - team
      - costCenter
    retentionPeriod: 720h
    compactSourceAfterRollup: false
```

### `spec` 基础与选择器字段

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `selector.namespaceSelector` | `*LabelSelector` | 空（匹配全部非排除 NS） | 按标签筛选目标租户 Namespace |
| `selector.namespaces` | `[]string` | 空 | 显式指定纳入计量的 Namespace 白名单 |
| `selector.excludeNamespaces` | `[]string` | `["kube-system","kube-public","kube-node-lease","metering-system"]` | 排除的系统或非租户 Namespace |
| `selector.labelSelector` | `*LabelSelector` | 空 | 按标签筛选目标资源（Pod / PVC / VolumeSnapshot / Service / ResourceQuota） |
| `selector.resourceTypes` | `[]MeteredResourceKind` | `["Pod","PersistentVolumeClaim"]` | 启用的计量资源类型；支持 `Pod`、`PersistentVolumeClaim`、`VolumeSnapshot`、`Service`、`Node`、`ResourceQuota` |
| `paused` | `bool` | `false` | 设为 `true` 时暂停周期巡检与计量扫描（保留存量账本） |
| `archiveNamespace` | `string` | 空 | 可选集中归档 Namespace；在源 Namespace `Terminating` 刷盘时写入带 `sourceNamespace` 的已封账副本 |
| `windowDuration` | `*Duration` | `1h` | 对齐的 UTC 时间窗口大小（范围 `1m` ~ `24h`，**创建后不可变**） |
| `collectionInterval` | `*Duration` | `1m` | 运行中资源的周期性水位线推进间隔（至少 `10s`） |
| `retentionPeriod` | `*Duration` | `168h` | 已封账 `ResourceUsage` 记录（`windowClosed=true`）的保留时长（设为 `0s` 关闭自动删除） |

### `spec.podPolicy` 与 `spec.nodeMetering` 字段

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `podPolicy.startPolicy` | `PodStartPolicy` | `Scheduled` | Pod 计量起点策略：`Scheduled`（绑定节点后）或 `Running`（容器启动后） |
| `podPolicy.resourcePolicy` | `ResourceCalculationPolicy` | `Requests` | 资源配额计算策略：`Requests`（优先 KEP-753 `allocatedResources` 回退 `requests`）、`RequestsOrLimits`（缺省回退 `limits`）、`MaxRequestsLimits`（逐项取两者较大值） |
| `podPolicy.includeOverhead` | `bool` | `false` | 是否将 `pod.Spec.Overhead` 累加到 Pod 有效资源配额中 |
| `podPolicy.includeDRA` | `*bool` | `true` | 是否解析并计量 DRA `ResourceClaim`（`dra.resource.k8s.io/<deviceClassName>`） |
| `nodeMetering.tenantNamespaceLabel` | `string` | `metering.scclabs.dev/tenant-namespace` | 启用 `Node` 计量时，用于将节点归属到目标租户 Namespace 的标签键 |
| `nodeMetering.nodeSelector` | `*LabelSelector` | 空 | 启用 `Node` 计量时筛选目标集群节点的标签选择器 |

### `spec.dimensions` 字段（9 层元数据提取）

提取覆盖顺序为 `NamespaceLabels → NamespaceAnnotations → WorkloadLabels → WorkloadAnnotations → NodeLabels → ResourceLabels → ResourceAnnotations → BuiltinFields → Extra`（最多保留 64 个键），最后执行 `keyAliases` 重命名：

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `dimensions.namespaceLabels` | `[]string` | 空 | 从租户 Namespace 提取的标签键 |
| `dimensions.namespaceAnnotations` | `[]string` | 空 | 从租户 Namespace 提取的注解键 |
| `dimensions.workloadLabels` | `[]string` | 空 | 从溯源根负载对象提取的标签键 |
| `dimensions.workloadAnnotations` | `[]string` | 空 | 从溯源根负载对象提取的注解键 |
| `dimensions.nodeLabels` | `[]string` | 空 | 从 Pod 调度所在 Node 或被计量 Node 提取的标签键 |
| `dimensions.resourceLabels` | `[]string` | 空 | 从被计量资源对象提取的标签键 |
| `dimensions.resourceAnnotations` | `[]string` | 空 | 从被计量资源对象提取的注解键 |
| `dimensions.builtinFields` | `[]string` | 空 | 提取资源内置字段，支持 `priorityClassName`、`runtimeClassName`、`qosClass`、`nodeName` |
| `dimensions.keyAliases` | `map[string]string` | 空 | 维度键重命名映射（`sourceKey: targetKey`） |

### `spec.export` 字段（外部导出管道与导出确认保持）

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `export.webhook` | `*WebhookSinkSpec` | 空 | HTTP Webhook Sink：`url`（必填）、`format`（`json`/`cloudevents`/`focus`，默认 `json`）、`headers`、`secretRef.{name,namespace}`（读取 `bearerToken`/`token` 与 `hmacSecret`）、`timeout`、`insecureSkipVerify` |
| `export.s3` | `*S3SinkSpec` | 空 | S3 兼容存储 Sink（原生 SigV4）：`bucket`（必填）、`endpoint`、`region`、`prefix`、`usePathStyle`、`format`（默认 `json`）、`secretRef.{name,namespace}`（读取 `accessKeyId`/`secretAccessKey`/`sessionToken`）、`timeout` |
| `export.file` | `*FileSinkSpec` | 空 | 本地文件系统 Sink：`directory`（必填）、`format`（默认 `json`），按 `YYYYMMDDHH` 分区原子写 `.jsonl` |
| `export.requireExportBeforeDelete` | `*bool` | 配置 Sink 时默认 `true` | 是否在完成导出前阻塞 TTL 自动删除 |
| `export.exportMaxHoldPeriod` | `*Duration` | `24h` | 未成功导出记录超过 TTL 后的最大额外保留期上限 |
| `export.includeSummaries` | `bool` | `false` | 是否同时将已封账的 `ResourceUsageSummary` 导出至配置 Sink |

### `spec.rollup` 字段（周期汇总）

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `rollup.enabled` | `bool` | `false` | 是否启用 `ResourceUsageSummary` 周期聚合 |
| `rollup.windowDuration` | `*Duration` | `24h` | 汇总 UTC 时间桶大小（不得低于 `1m`） |
| `rollup.groupBy` | `[]RollupGroupBy` | `["Workload"]` | 汇总分组键，支持 `Namespace`、`Workload`、`ResourceKind` |
| `rollup.dimensionKeys` | `[]string` | 空 | 指定参与汇总分组并透传写入 `ResourceUsageSummary.spec.dimensions` 的维度键 |
| `rollup.retentionPeriod` | `*Duration` | `720h` | 已封账 `ResourceUsageSummary` 的 TTL 保留时长（设为 `0s` 关闭自动删除） |
| `rollup.compactSourceAfterRollup` | `bool` | `false` | 汇总记录封账（且满足导出条件）后自动清理已汇总且已导出/无需导出的源 `ResourceUsage` |

### `status` 字段说明

| 字段 | 类型 | 说明 |
|---|---|---|
| `observedNamespaces` | `int32` | 最近一次全量调谐命中的活跃租户 Namespace 数量 |
| `observedResources` | `int32` | 最近一次全量调谐观察到的活跃被计量资源总数 |
| `overlappingMeters` | `[]string` | 与当前策略在匹配 Namespace 和启用 `resourceTypes` 上存在交集的其他策略名称 |
| `lastSyncTime` | `*Time` | 最近一次全量调谐完成时间 |
| `conditions` | `[]Condition` | 策略状态条件：`Ready`、`Paused`、`OverlapDetected` |

---

## 2. ResourceUsage（Namespaced 作用域，简称 `rusage`）

每条 `ResourceUsage` 创建在被计量资源所在的租户 `Namespace` 下（或在源命名空间 `Terminating` 刷盘归档时复制写入 `archiveNamespace`），代表单个资源在一个对齐 UTC 桶 `[windowStart, windowEnd)` 内的计量切片。

### 标准索引标签（`metadata.labels`）

| 标签键 | 说明 |
|---|---|
| `metering.scclabs.dev/meter` | 关联的 `ResourceMeter` 名称 |
| `metering.scclabs.dev/resource-kind` | 被计量资源类型（`Pod`、`PersistentVolumeClaim`、`VolumeSnapshot`、`Service`、`Node`、`ResourceQuota`） |
| `metering.scclabs.dev/workload-kind` | 顶层根负载类型（如 `Deployment`、`StatefulSet`、`PyTorchJob`） |
| `metering.scclabs.dev/workload-name` | 顶层根负载名称 |
| `metering.scclabs.dev/window-start` | 对齐的 UTC 窗口起点时间戳（`YYYYMMDDHHMM`） |
| `metering.scclabs.dev/window-closed` | 窗口是否已封账锁定（`"true"` / `"false"`） |
| `metering.scclabs.dev/exported` | 仅当策略配置了外部 Sink 时标注是否已成功导出（`"true"` / `"false"`） |
| `metering.scclabs.dev/cluster` | 当控制器启用 `--cluster-name` 时标注来源集群标识 |
| `metering.scclabs.dev/source-namespace` | 在 `Terminating` 刷盘写入 `archiveNamespace` 副本时标注原始租户 Namespace |

### 字段参考

| 字段 | 类型 | 说明 |
|---|---|---|
| `spec.meterRef` | `string` | 关联的 `ResourceMeter` 名称 |
| `spec.clusterName` | `string` | 来源集群名称快照 |
| `spec.sourceNamespace` | `string` | 原始租户 Namespace（集中归档副本时填充） |
| `spec.resourceRef` | `ObjectReference` | 被计量资源对象引用（`apiVersion`、`kind`、`name`、`uid`） |
| `spec.workloadRef` | `ObjectReference` | 溯源解析出的顶层根负载（独立资源则指向自身） |
| `spec.ownerChain` | `[]ObjectReference` | 从直接父控制器到顶层根负载的控制链 |
| `spec.windowStart` / `spec.windowEnd` | `Time` | 对齐后的 UTC 窗口起止边界 `[windowStart, windowEnd)` |
| `spec.retentionPeriod` | `*Duration` | 封账后生效的 TTL 保留时长快照 |
| `spec.exportRequired` | `bool` | 是否要求在 TTL 删除前完成外部 Sink 导出 |
| `spec.exportMaxHoldPeriod` | `*Duration` | 未导出记录允许超出 TTL 的最大额外保留时长快照 |
| `status.activeRange` | `*ActiveTimeRange` | 窗口内实际活跃起止时间（`startTime`、`endTime`）与上次积分水位线（`lastSampleTime`） |
| `status.activeSeconds` | `int64` | 窗口内累计活跃秒数 |
| `status.requests` | `ResourceList` | 最新生效的标准 K8s 资源配额快照（含 `dra.resource.k8s.io/*` 与 `service.k8s.io/loadbalancer`） |
| `status.usage.cpuMilliCoreSeconds` | `int64` | 累计 CPU 请求毫核·秒（`1 Core * 1h = 3,600,000`） |
| `status.usage.memoryByteSeconds` | `int64` | 累计内存请求字节·秒 |
| `status.usage.ephemeralStorageByteSeconds` | `int64` | 累计临时存储请求字节·秒 |
| `status.usage.storageByteSeconds` | `int64` | 累计已绑定 PVC 持久存储（及 Quota storage）字节·秒 |
| `status.usage.snapshotStorageByteSeconds` | `int64` | 累计 `VolumeSnapshot` `restoreSize` 字节·秒 |
| `status.usage.extendedSeconds` | `map[string]int64` | 累计扩展设备资源单位·秒（如 `nvidia.com/gpu`、`amd.com/gpu`、`rdma/hca`、`dra.resource.k8s.io/*`、`service.k8s.io/loadbalancer`） |
| `status.dimensions` | `map[string]string` | 提取的客观元数据维度（PVC 自动附带 `storageClassName`/`volumeMode`、LB Service 附带 `loadBalancerClass`、VolumeSnapshot 附带 `volumeSnapshotClassName`） |
| `status.windowClosed` | `bool` | 是否已封账只读 |
| `status.exported` | `bool` | 是否已成功导出至全部配置的 Sink |
| `status.exportedAt` | `*Time` | 导出完成时间 |
| `status.exportAttempts` | `int32` | 已执行导出尝试次数 |
| `status.lastExportError` | `string` | 最近一次导出错误信息（最长截断至 1024 字节） |
| `status.lastUpdateTime` | `*Time` | 最近一次状态更新墙钟时间 |
| `status.conditions` | `[]Condition` | 状态条件：`Ready`、`Exported` |

---

## 3. ResourceUsageSummary（Namespaced 作用域，简称 `rusummary`）

当 `ResourceMeter.spec.rollup.enabled: true` 时，由 `ResourceUsageSummaryReconciler` 在租户 `Namespace` 下创建并维护，按 `rollup.windowDuration` 对齐聚合已封账的 `ResourceUsage` 明细。

### 标准索引标签（`metadata.labels`）

- 固定包含：`metering.scclabs.dev/meter`、`metering.scclabs.dev/window-start`、`metering.scclabs.dev/window-closed`；
- 按配置可选附带：`metering.scclabs.dev/workload-kind` 与 `metering.scclabs.dev/workload-name`（当 `groupBy` 包含 `Workload`）、`metering.scclabs.dev/resource-kind`（当 `groupBy` 包含 `ResourceKind`）、`metering.scclabs.dev/cluster`（当配置 `--cluster-name`）、`metering.scclabs.dev/exported`（当开启 `export.includeSummaries`）。

### 字段参考

| 字段 | 类型 | 说明 |
|---|---|---|
| `spec.meterRef` | `string` | 关联的 `ResourceMeter` 名称 |
| `spec.clusterName` | `string` | 来源集群名称快照 |
| `spec.windowStart` / `spec.windowEnd` | `Time` | 对齐后的 Rollup UTC 窗口起止边界 `[windowStart, windowEnd)` |
| `spec.groupBy` | `[]RollupGroupBy` | 生成本汇总记录所采用的分组键列表 |
| `spec.workloadRef` | `*ObjectReference` | 按 `Workload` 分组时对应的根负载引用 |
| `spec.resourceKind` | `MeteredResourceKind` | 按 `ResourceKind` 分组时对应的资源类型 |
| `spec.dimensions` | `map[string]string` | 按 `rollup.dimensionKeys` 提取并共享于该分组的维度键值对 |
| `spec.retentionPeriod` | `*Duration` | 封账后生效的 TTL 保留时长快照（默认 `720h`） |
| `spec.exportRequired` | `bool` | 是否要求在 TTL 删除前完成外部 Sink 导出 |
| `spec.exportMaxHoldPeriod` | `*Duration` | 未导出汇总记录允许超出 TTL 的最大额外保留时长快照 |
| `status.recordCount` | `int32` | 聚合进本汇总的源 `ResourceUsage` 记录数 |
| `status.activeSeconds` | `int64` | 聚合的源记录 `activeSeconds` 总和 |
| `status.usage` | `UsageQuantities` | 聚合后的无损资源·秒总和（含 `cpuMilliCoreSeconds`、`memoryByteSeconds`、`ephemeralStorageByteSeconds`、`storageByteSeconds`、`snapshotStorageByteSeconds` 与 `extendedSeconds`） |
| `status.windowClosed` | `bool` | 汇总桶时间结束且无重叠未封账源窗口后置为 `true` |
| `status.exported` | `bool` | 是否已成功导出至配置 Sink |
| `status.exportedAt` | `*Time` | 导出完成时间 |
| `status.exportAttempts` | `int32` | 已执行导出尝试次数 |
| `status.lastExportError` | `string` | 最近一次导出错误信息 |
| `status.lastUpdateTime` | `*Time` | 最近一次状态更新墙钟时间 |
| `status.conditions` | `[]Condition` | 状态条件：`Ready`、`Exported` |

---

## 4. CEL 校验保证与 TTL 导出保持语义

### CEL 校验规则（`x-kubernetes-validations`）

1. **`ResourceMeter`**：
   - `windowDuration` 必须介于 `1m` 与 `24h` 之间，且设置后不可变（采用语义时长 `duration(self.windowDuration) == duration(oldSelf.windowDuration)` 比较，兼容 `"1h"` 与 `"1h0m0s"` 格式）；
   - `collectionInterval` 不低于 `10s`；`retentionPeriod` 必须为非负时长（`>= 0s`）。
2. **`ResourceUsage`**：
   - `spec.meterRef`、`spec.resourceRef`、`spec.windowStart`、`spec.windowEnd` 创建后不可修改，且 `windowEnd > windowStart`；
   - 根对象级规则强制保证 `status.windowClosed` 一旦为 `true`，任何更新均不得将其回退为 `false`（即便请求体省略 `status` 亦无法绕过）。
3. **`ResourceUsageSummary`**：
   - `spec.meterRef`、`spec.windowStart`、`spec.windowEnd` 创建后不可修改，且 `windowEnd > windowStart`；
   - 根对象级规则同样强制保证 `status.windowClosed` 不可由 `true` 回退为 `false`。

### TTL 保留与导出保持语义（TTL Hold）

- `ResourceUsageReconciler` 负责定时检查并清理过期 `ResourceUsage` 记录；当启用汇总后，`ResourceUsageSummaryReconciler` 以同样规则清理过期 `ResourceUsageSummary` 记录。
- **标准过期时刻**：`windowEnd + retentionPeriod`（若 `retentionPeriod` 未设置或 `<= 0s`，则关闭自动删除）。
- **导出保持（Export Hold）**：若记录满足 `spec.exportRequired == true && !status.exported`，控制器会暂缓 TTL 删除，将删除时间延后至最多 `windowEnd + retentionPeriod + exportMaxHoldPeriod`（`exportMaxHoldPeriod` 默认 `24h`）。一旦导出完成（`status.exported == true`）或最大持有期届满，控制器即执行删除。

---

## 5. 常用查询命令

```bash
# 查看全局计量策略状态（含 Paused 与 Ready 列）
kubectl get rmeter

# 租户查看自身 Namespace 用量明细与汇总
kubectl get rusage -n <tenant-namespace>
kubectl get rusummary -n <tenant-namespace>

# 平台计费系统拉取指定 UTC 整点已封账且未导出的切片
kubectl get rusage -A \
  -l metering.scclabs.dev/window-closed=true,metering.scclabs.dev/exported=false,metering.scclabs.dev/window-start=202612060400

# 按来源集群或归档原始 Namespace 筛选
kubectl get rusage -n metering-archive \
  -l metering.scclabs.dev/source-namespace=team-alpha
```
