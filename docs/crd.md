# CRD 与 API 参考

API Group 为 `metering.scclabs.dev/v1alpha1`，包含 `ResourceMeter`（Cluster 作用域计量策略）与 `ResourceUsage`（Namespaced 作用域租户计量账本）。

## 1. ResourceMeter（Cluster 作用域，简称 `rmeter`）

### 示例配置

```yaml
apiVersion: metering.scclabs.dev/v1alpha1
kind: ResourceMeter
metadata:
  name: cluster-default
spec:
  selector:
    excludeNamespaces:
      - kube-system
      - kube-public
      - kube-node-lease
      - metering-system
  windowDuration: 1h
  collectionInterval: 1m
  retentionPeriod: 168h
  dimensions:
    namespaceLabels:
      - team
      - cost-center
    resourceLabels:
      - tier
    nodeLabels:
      - node.kubernetes.io/instance-type
      - nvidia.com/gpu.product
```

### `spec` 字段说明

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `selector.namespaceSelector` | `*LabelSelector` | 空（匹配全部非排除 NS） | 按标签筛选目标租户 Namespace |
| `selector.namespaces` | `[]string` | 空 | 显式指定纳入计量的 Namespace 白名单 |
| `selector.excludeNamespaces` | `[]string` | `["kube-system","kube-public","kube-node-lease","metering-system"]` | 排除的系统或非租户 Namespace |
| `selector.labelSelector` | `*LabelSelector` | 空 | 按标签筛选目标 Pod / PVC |
| `selector.resourceTypes` | `[]MeteredResourceKind` | `["Pod","PersistentVolumeClaim"]` | 限制计量的基础资源类型 |
| `windowDuration` | `Duration` | `1h` | 对齐的 UTC 时间窗口大小（如 `15m`、`1h`、`24h`；低于 `1m` 将钳位至 `1m`） |
| `collectionInterval` | `Duration` | `1m` | 运行中资源的周期性水位线推进间隔（低于 `10s` 将钳位至 `10s`） |
| `retentionPeriod` | `Duration` | `168h` | 已封账记录（`windowClosed=true`）的保留时长（设为 `0s` 关闭自动删除） |
| `dimensions.namespaceLabels` | `[]string` | 空 | 从租户 Namespace 提取到 `status.dimensions` 的标签键 |
| `dimensions.resourceLabels` | `[]string` | 空 | 从被计量 Pod / PVC 提取到 `status.dimensions` 的标签键（同名覆盖 Namespace 标签） |
| `dimensions.nodeLabels` | `[]string` | 空 | 从 Pod 所在 Node 提取到 `status.dimensions` 的标签键（如实例规格、GPU 卡型） |

### `status` 字段说明

| 字段 | 类型 | 说明 |
|---|---|---|
| `observedNamespaces` | `int32` | 最近一次全量调谐命中的租户 Namespace 数量 |
| `lastSyncTime` | `*Time` | 最近一次全量调谐完成时间 |
| `conditions` | `[]Condition` | 策略状态条件（如 `Ready`） |

---

## 2. ResourceUsage（Namespaced 作用域，简称 `rusage`）

每条 `ResourceUsage` 创建在被计量资源所在的租户 `Namespace` 下，代表单个资源在一个对齐 UTC 桶 `[windowStart, windowEnd)` 内的计量切片。

### 标准索引标签（`metadata.labels`）

| 标签键 | 说明 |
|---|---|
| `metering.scclabs.dev/meter` | 关联的 `ResourceMeter` 名称 |
| `metering.scclabs.dev/resource-kind` | `Pod` 或 `PersistentVolumeClaim` |
| `metering.scclabs.dev/workload-kind` | 顶层根负载类型（如 `Deployment`、`StatefulSet`、`PyTorchJob`） |
| `metering.scclabs.dev/workload-name` | 顶层根负载名称 |
| `metering.scclabs.dev/window-start` | 对齐的 UTC 窗口起点时间戳（`YYYYMMDDHHMM`） |
| `metering.scclabs.dev/window-closed` | 窗口是否已封账锁定（`"true"` / `"false"`） |

### 字段参考

| 字段 | 类型 | 说明 |
|---|---|---|
| `spec.meterRef` | `string` | 关联的 `ResourceMeter` 名称 |
| `spec.resourceRef` | `ObjectReference` | 被计量的 Pod 或 PVC 引用（`apiVersion`、`kind`、`name`、`uid`） |
| `spec.workloadRef` | `ObjectReference` | 溯源解析出的顶层根负载（独立资源则指向自身） |
| `spec.ownerChain` | `[]ObjectReference` | 从直接父控制器到顶层根负载的控制链 |
| `spec.windowStart` / `spec.windowEnd` | `Time` | 对齐后的 UTC 窗口起止边界 `[windowStart, windowEnd)` |
| `spec.retentionPeriod` | `Duration` | 封账后生效的保留时长快照 |
| `status.activeRange` | `ActiveTimeRange` | 窗口内实际活跃起止时间（`startTime`、`endTime`）与上次积分水位线（`lastSampleTime`） |
| `status.activeSeconds` | `int64` | 窗口内累计活跃秒数 |
| `status.requests` | `ResourceList` | 最新生效的标准 K8s 资源请求快照（如 `cpu`、`memory`、`nvidia.com/gpu`、`storage`） |
| `status.usage.cpuMilliCoreSeconds` | `int64` | 累计 CPU 请求毫核·秒（`1 Core * 1h = 3,600,000`） |
| `status.usage.memoryByteSeconds` | `int64` | 累计内存请求字节·秒 |
| `status.usage.ephemeralStorageByteSeconds` | `int64` | 累计临时存储请求字节·秒 |
| `status.usage.storageByteSeconds` | `int64` | 累计已绑定 PVC 持久存储字节·秒 |
| `status.usage.extendedSeconds` | `map[string]int64` | 累计扩展设备资源单位·秒（如 `nvidia.com/gpu`、`amd.com/gpu`、`rdma/hca`） |
| `status.dimensions` | `map[string]string` | 提取的客观元数据维度（PVC 自动附带 `storageClassName` 与 `volumeMode`） |
| `status.windowClosed` | `bool` | 是否已封账只读 |
| `status.lastUpdateTime` | `*Time` | 最近一次状态更新墙钟时间 |
| `status.conditions` | `[]Condition` | 标准 Kubernetes 状态条件（如 `Ready`） |

---

## 3. 常用查询命令

```bash
# 查看全局计量策略状态
kubectl get rmeter

# 租户查看自身 Namespace 用量
kubectl get rusage -n <tenant-namespace>

# 平台计费系统拉取指定 UTC 整点已封账切片
kubectl get rusage -A \
  -l metering.scclabs.dev/window-closed=true,metering.scclabs.dev/window-start=202612060400
```
