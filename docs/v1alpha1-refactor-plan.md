# `v1alpha1` 重构落地方案：面向多租户 Namespace 与通用负载的纯计量算子

本文档定义 `scclabs/metering` 在 `metering.scclabs.dev/v1alpha1` 版本上的破坏性收敛与重构实施方案。重构目标是使算子聚焦于**以 Kubernetes Namespace 为租户边界、面向任意通用 Workload、提供无损计算与存储请求量（Requests）计量数据**，彻底剥离计费定价耦合，并大幅精简架构复杂度。

---

## 1. 核心设计原则与架构减法

### 1.1 四大设计目标
1. **以 Namespace 为唯一租户锚点**：计量账本（`ResourceUsage`）就地写入被计量资源所在的租户 `Namespace`；租户通过原生 K8s RBAC 自助查询本命名空间数据，平台通过标准索引标签跨命名空间拉取结算。
2. **面向通用 Workload**：通过 `metadata.ownerReferences` + `PartialObjectMetadata` 缓存链通用解析顶层根负载，零配置兼容原生控制器（Deployment / StatefulSet / DaemonSet / Job / CronJob）、开源框架（PyTorchJob / RayCluster / VolcanoJob / SparkApplication / LeaderWorkerSet）与任意自定义 CRD。
3. **准确的计算与存储请求量计量**：覆盖 CPU、Memory、EphemeralStorage、PVC Storage 及任意异构扩展设备（GPU / NPU / MIG / RDMA 等），修正未调度排队期多算、短任务删除漏算、CPU 整除截断及原地扩缩容覆盖历史窗口等问题。
4. **只计量、不参与计费**：彻底移除金额（`cost`）、计费单位（`unit`）及私有平台概念（`workspace.scclabs.dev/*`、`provisioningTier` 等硬编码字段），统一通过声明式标签提取器输出客观元数据维度（`dimensions`）。

### 1.2 关键简化决策（KISS 减法）
- **不新增第 3 个 CRD**：仅保留 `ResourceMeter` 与 `ResourceUsage` 两个 CRD。将 `ResourceMeter` 调整为 `Cluster` 作用域作为全局策略，避免维护额外的预聚合 CRD 及双写一致性复杂度；实时租户汇总视图通过内置 Prometheus Counter 指标直接提供。
- **砍掉“无窗口累计模式”，统一为对齐的 UTC 时间窗口模型**：`windowDuration` 默认 `1h`，所有 `ResourceUsage` 均对齐固定 UTC 桶边界（如 `[10:00:00Z, 11:00:00Z)`），彻底消除双分支代码、跨租户命名冲突及历史账本无限改写。
- **严禁向业务 Pod / PVC 注入 Finalizer**：采用 `controller-runtime` Informer 事件监听（含 `Delete` 事件最终快照捕获）+ 周期窗口推进双驱动，绝不因计量算子故障阻塞集群 Pod 销毁或节点驱逐。
- **不设置跨作用域级联删除 `OwnerReference`**：修改或重建 `ResourceMeter` 策略不应误删租户命名空间中尚未结算的历史账单；`ResourceUsage` 生命周期仅由自身 `spec.retentionPeriod` 到期自动 GC 或租户 `Namespace` 删除自然回收。
- **无状态水位线增量积分（Watermark Checkpointing）**：不维护变配历史切片或易丢失的进程内存累加器，仅利用 `status.activeRange.lastSampleTime` 与上一阶段 `status.requests` 做纯整数增量累加，原生支持 KEP-753 原地扩缩容与 PVC 在线扩容。

---

## 2. `v1alpha1` API / CRD 重构规范

### 2.1 标准标签与注解常量（`api/v1alpha1`）

每条 `ResourceUsage` 创建/更新时由控制器自动维护以下标准查询标签，供平台计费拉取与租户筛选：

| 标签键 | 示例值 | 用途 |
|---|---|---|
| `metering.scclabs.dev/meter` | `cluster-default` | 产出该记录的 `ResourceMeter` 名称 |
| `metering.scclabs.dev/resource-kind` | `Pod` / `PersistentVolumeClaim` | 被计量基础资源类型 |
| `metering.scclabs.dev/workload-kind` | `Deployment` / `PyTorchJob` / `Pod` | 溯源解析出的顶层根负载 Kind |
| `metering.scclabs.dev/workload-name` | `llama3-sft` | 顶层根负载名称（DNS-1123 裁剪至 `<=63` 字符） |
| `metering.scclabs.dev/window-start` | `202612061000` | 对齐后的 UTC 窗口起点（`YYYYMMDDHHMM`） |
| `metering.scclabs.dev/window-closed` | `true` / `false` | 窗口是否已封账只读（计费系统仅拉取 `true`） |

### 2.2 `ResourceMeter`（改为 `Cluster` 作用域）

修改文件：`api/v1alpha1/resourcemeter_types.go`

```go
// MeteredResourceKind defines supported base Kubernetes resource kinds.
// +kubebuilder:validation:Enum=Pod;PersistentVolumeClaim
type MeteredResourceKind string

const (
	MeteredKindPod MeteredResourceKind = "Pod"
	MeteredKindPVC MeteredResourceKind = "PersistentVolumeClaim"
)

// DimensionExtractorSpec configures declarative label propagation into ResourceUsage.status.dimensions.
type DimensionExtractorSpec struct {
	// NamespaceLabels lists label keys copied from the tenant Namespace.
	// +optional
	NamespaceLabels []string `json:"namespaceLabels,omitempty"`

	// ResourceLabels lists label keys copied from the metered Pod or PVC (overrides NamespaceLabels on key collision).
	// +optional
	ResourceLabels []string `json:"resourceLabels,omitempty"`

	// NodeLabels lists label keys copied from the scheduled Node of a Pod (e.g. node.kubernetes.io/instance-type, nvidia.com/gpu.product).
	// +optional
	NodeLabels []string `json:"nodeLabels,omitempty"`
}

// ResourceSelector defines which tenant namespaces and resources to meter.
type ResourceSelector struct {
	// NamespaceSelector filters target tenant Namespaces by labels (empty matches all non-excluded Namespaces).
	// +optional
	NamespaceSelector *metav1.LabelSelector `json:"namespaceSelector,omitempty"`

	// Namespaces restricts metering to an explicit allowlist of Namespace names when non-empty.
	// +optional
	Namespaces []string `json:"namespaces,omitempty"`

	// ExcludeNamespaces skips system or unmanaged Namespaces.
	// Defaults to ["kube-system", "kube-public", "kube-node-lease", "metering-system"] when nil.
	// +optional
	ExcludeNamespaces []string `json:"excludeNamespaces,omitempty"`

	// LabelSelector filters target Pods and PVCs by labels.
	// +optional
	LabelSelector *metav1.LabelSelector `json:"labelSelector,omitempty"`

	// ResourceTypes restricts metered resource kinds. Defaults to ["Pod", "PersistentVolumeClaim"] when empty.
	// +optional
	ResourceTypes []MeteredResourceKind `json:"resourceTypes,omitempty"`
}

// ResourceMeterSpec defines the cluster-wide metering policy.
type ResourceMeterSpec struct {
	// Selector defines which tenant namespaces and workload resources to meter.
	// +optional
	Selector ResourceSelector `json:"selector,omitempty"`

	// WindowDuration is the deterministic UTC bucket size (e.g. "1h", "15m").
	// +optional
	// +kubebuilder:default="1h"
	WindowDuration metav1.Duration `json:"windowDuration,omitempty"`

	// CollectionInterval is the periodic watermark advancement interval for running resources.
	// +optional
	// +kubebuilder:default="1m"
	CollectionInterval metav1.Duration `json:"collectionInterval,omitempty"`

	// RetentionPeriod defines how long closed ResourceUsage records are kept before TTL deletion.
	// Set to "0s" to disable automatic deletion.
	// +optional
	// +kubebuilder:default="168h"
	RetentionPeriod metav1.Duration `json:"retentionPeriod,omitempty"`

	// Dimensions configures generic metadata label extraction from Namespace, Pod/PVC, and Node.
	// +optional
	Dimensions DimensionExtractorSpec `json:"dimensions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=rmeter
// +kubebuilder:printcolumn:name="Window",type="string",JSONPath=".spec.windowDuration"
// +kubebuilder:printcolumn:name="Interval",type="string",JSONPath=".spec.collectionInterval"
// +kubebuilder:printcolumn:name="Retention",type="string",JSONPath=".spec.retentionPeriod"
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"
type ResourceMeter struct { ... }
```

### 2.3 `ResourceUsage`（保持 `Namespaced` 作用域，落在租户 Namespace）

修改文件：`api/v1alpha1/resourceusage_types.go`

```go
// ObjectReference uniquely identifies a Kubernetes object within the same Namespace.
type ObjectReference struct {
	// APIVersion of the object (e.g. "v1", "apps/v1", "kubeflow.org/v1").
	// +optional
	APIVersion string `json:"apiVersion,omitempty"`

	// Kind of the object (e.g. "Pod", "Deployment", "PyTorchJob", "PersistentVolumeClaim").
	// +required
	Kind string `json:"kind"`

	// Name of the object.
	// +required
	Name string `json:"name"`

	// UID of the object.
	// +optional
	UID string `json:"uid,omitempty"`
}

// ResourceUsageSpec defines the immutable identity and UTC bucket of a usage slice.
type ResourceUsageSpec struct {
	// MeterRef is the name of the Cluster-scoped ResourceMeter policy.
	// +required
	MeterRef string `json:"meterRef"`

	// ResourceRef identifies the metered Pod or PersistentVolumeClaim in this Namespace.
	// +required
	ResourceRef ObjectReference `json:"resourceRef"`

	// WorkloadRef identifies the resolved top-level root controller/workload (or self when standalone).
	// +required
	WorkloadRef ObjectReference `json:"workloadRef"`

	// OwnerChain records intermediate owners from immediate controller up to WorkloadRef (excluding ResourceRef).
	// +optional
	OwnerChain []ObjectReference `json:"ownerChain,omitempty"`

	// WindowStart is the aligned UTC bucket start boundary (inclusive).
	// +required
	WindowStart metav1.Time `json:"windowStart"`

	// WindowEnd is the aligned UTC bucket end boundary (exclusive).
	// +required
	WindowEnd metav1.Time `json:"windowEnd"`

	// RetentionPeriod snapshots the TTL duration applied once WindowClosed becomes true.
	// +optional
	RetentionPeriod *metav1.Duration `json:"retentionPeriod,omitempty"`
}

// ActiveTimeRange tracks the resource's actual active overlap and watermark within [WindowStart, WindowEnd).
type ActiveTimeRange struct {
	// StartTime is when the resource became active within this window.
	// +required
	StartTime metav1.Time `json:"startTime"`

	// EndTime is when the resource stopped or reached WindowEnd (set when closed or terminated).
	// +optional
	EndTime *metav1.Time `json:"endTime,omitempty"`

	// LastSampleTime is the watermark timestamp up to which resource-seconds have been integrated.
	// +required
	LastSampleTime metav1.Time `json:"lastSampleTime"`
}

// UsageQuantities stores lossless cumulative resource-time integrals in base integer units.
type UsageQuantities struct {
	// CPUMilliCoreSeconds accumulates requested CPU in millicore-seconds (1 core * 1s = 1000).
	// +optional
	CPUMilliCoreSeconds int64 `json:"cpuMilliCoreSeconds,omitempty"`

	// MemoryByteSeconds accumulates requested memory in byte-seconds.
	// +optional
	MemoryByteSeconds int64 `json:"memoryByteSeconds,omitempty"`

	// EphemeralStorageByteSeconds accumulates requested pod ephemeral-storage in byte-seconds.
	// +optional
	EphemeralStorageByteSeconds int64 `json:"ephemeralStorageByteSeconds,omitempty"`

	// StorageByteSeconds accumulates bound PVC storage in byte-seconds.
	// +optional
	StorageByteSeconds int64 `json:"storageByteSeconds,omitempty"`

	// ExtendedSeconds accumulates any extended/device-plugin resources (e.g. "nvidia.com/gpu", "rdma/hca") in unit-seconds.
	// +optional
	ExtendedSeconds map[string]int64 `json:"extendedSeconds,omitempty"`
}

// ResourceUsageStatus defines the observed usage ledger state.
type ResourceUsageStatus struct {
	// ActiveRange records the active lifecycle overlap and integration watermark inside this window.
	// +optional
	ActiveRange *ActiveTimeRange `json:"activeRange,omitempty"`

	// ActiveSeconds is the total active duration integrated in this window so far.
	// +optional
	ActiveSeconds int64 `json:"activeSeconds,omitempty"`

	// Requests snapshots the latest effective Kubernetes resource requests (standard ResourceList).
	// +optional
	Requests corev1.ResourceList `json:"requests,omitempty"`

	// Usage holds the accumulated lossless resource-seconds within [WindowStart, WindowEnd).
	// +optional
	Usage UsageQuantities `json:"usage,omitempty"`

	// Dimensions holds extracted metadata labels (from Namespace, Resource, Node, or PVC StorageClass/VolumeMode).
	// +optional
	Dimensions map[string]string `json:"dimensions,omitempty"`

	// WindowClosed locks this record once the UTC window has elapsed or the resource has permanently terminated/deleted.
	// +optional
	WindowClosed bool `json:"windowClosed,omitempty"`

	// LastUpdateTime is the wall-clock timestamp of the latest status update.
	// +optional
	LastUpdateTime *metav1.Time `json:"lastUpdateTime,omitempty"`

	// Conditions represent standard Kubernetes status conditions.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=rusage
// +kubebuilder:printcolumn:name="Kind",type="string",JSONPath=".spec.resourceRef.kind"
// +kubebuilder:printcolumn:name="Workload",type="string",JSONPath=".spec.workloadRef.name"
// +kubebuilder:printcolumn:name="WorkloadKind",type="string",JSONPath=".spec.workloadRef.kind"
// +kubebuilder:printcolumn:name="WindowStart",type="date",JSONPath=".spec.windowStart"
// +kubebuilder:printcolumn:name="ActiveSec",type="integer",JSONPath=".status.activeSeconds"
// +kubebuilder:printcolumn:name="Closed",type="boolean",JSONPath=".status.windowClosed"
type ResourceUsage struct { ... }
```

---

## 3. 核心算法与模块设计

### 3.1 模块划分（`pkg/metering`）

```text
pkg/metering/
  resources.go      # KEP-753 Pod 有效请求提取（含 AllocatedResources 原地扩缩容）与 PVC 容量提取
  window.go         # 对齐 UTC 桶切片、含 UID 防碰撞的幂等对象命名、水位线增量积分纯函数
  workload.go       # 基于 ownerReferences + PartialObjectMetadata 缓存的通用根负载解析器
  dimensions.go     # Namespace / Resource / Node 声明式维度提取与 PVC 存储属性提取
  metrics.go        # 租户维度 Prometheus Counter 指标定义与注册
```

### 3.2 计算与存储有效配额提取（`pkg/metering/resources.go`）

1. **Pod 有效请求（KEP-753 完整语义 + 原地扩缩容支持）**：
   - 构建容器生效配额映射：遍历 `pod.Status.ContainerStatuses` 与 `pod.Status.InitContainerStatuses`，若容器的 `AllocatedResources` 非空（K8s KEP-753 原地扩缩容已分配值），优先取 `AllocatedResources`，否则回退取 `pod.Spec` 对应容器的 `Resources.Requests`。
   - 收集 Pod 内出现的所有资源键名 `R`（包括 `cpu`、`memory`、`ephemeral-storage` 及所有包含 `/` 的扩展资源如 `nvidia.com/gpu`、`amd.com/gpu`、`huawei.com/Ascend910`、`rdma/hca` 等，不再硬编码厂商前缀）：
     - `regularSum[R]` = 所有常规容器的 `request[R]` 之和；
     - 遍历 `InitContainers`：若 `restartPolicy == Always`（原生 Sidecar），累加至 `sidecarSum[R]` 并更新 `initPeak[R] = max(initPeak[R], sidecarSum[R])`；否则（顺序启动 Init 容器）更新 `initPeak[R] = max(initPeak[R], sidecarSum[R] + request[R])`；
     - 最终 Pod 级有效请求：`effective[R] = max(regularSum[R] + sidecarSum[R], initPeak[R])`（与 kube-scheduler 节点预留及原生 `ResourceQuota` 口径完全一致）。
2. **PVC 有效存储容量**：
   - 仅当 `pvc.Status.Phase == corev1.ClaimBound` 时产生有效容量；
   - 优先读取实际已绑定容量 `pvc.Status.Capacity[corev1.ResourceStorage]`（准确反映在线扩容生效值），为空时回退 `pvc.Spec.Resources.Requests[corev1.ResourceStorage]`。

### 3.3 精准资源起止生命周期判定

1. **Pod 生命周期 `[podActiveStart, podActiveEnd)`**：
   - **未调度过滤**：若 `pod.Spec.NodeName == ""` 且未曾进入终止态，视为排队挂起中（未占用节点计算资源），**跳过计量**。
   - **起点 `podActiveStart`**：优先取 `PodScheduled` Condition（`Status == True`）的 `LastTransitionTime`；若不存在则取 `pod.Status.StartTime`；仍为空则不启动计量。
   - **终点 `podActiveEnd`**：
     - 若 `Phase` 为 `PodSucceeded` 或 `PodFailed`：取所有 `ContainerStatuses` / `InitContainerStatuses` 中最晚的 `Terminated.FinishedAt`（若全为空则回退当前观测时间或 `DeletionTimestamp`）；
     - 若捕获到 Informer `Delete` 事件且容器未记录 `FinishedAt`：取 `DeletionTimestamp`（或事件到达时间 `now`）。
2. **PVC 生命周期 `[pvcActiveStart, pvcActiveEnd)`**：
   - **未绑定过滤**：`pvc.Status.Phase != corev1.ClaimBound` 且无历史已开启记录时，**跳过计量**（解决 `WaitForFirstConsumer` 虚算问题）。
   - **起点 `pvcActiveStart`**：若已有活跃窗口记录则沿用；首次观测到 `ClaimBound` 时，若 `pvc.CreationTimestamp` 在当前窗口内且无单独绑定时间戳，取 `max(pvc.CreationTimestamp, firstObservedBoundTime)`（对于存量已绑定 PVC，回退取 `pvc.CreationTimestamp` 以保证算子重启/初次部署不漏算存量卷）。
   - **终点 `pvcActiveEnd`**：当 `pvc.Status.Phase == ClaimLost` 或捕获到 PVC `Delete` 事件（卷释放完成）时记录终点。

### 3.4 对齐 UTC 桶切片与防碰撞幂等命名（`pkg/metering/window.go`）

1. **对齐 UTC 桶边界**：
   - 给定资源活跃区间 `[activeStart, effectiveEnd)` 与步长 `step`（如 `1h`）：
   - 第一个桶起点固定对齐为 `bucketStart = activeStart.UTC().Truncate(step)`，桶终点为 `bucketEnd = bucketStart.Add(step)`（**注意**：`spec.windowStart` 始终为对齐整点如 `10:00:00Z`，确保全集群同一小时的记录拥有完全一致的 `window-start: 202612061000` 标签！资源实际 `10:15:00Z` 启动记录在 `status.activeRange.startTime`）。
2. **含 UID 短摘要的确定性对象名称（解决同名重建碰撞）**：
   - 格式：`<meter>-<kindShort>-<resourceName>-<uid6>-<YYYYMMDDHHMM>`（其中 `kindShort` 为 `pod` 或 `pvc`，`uid6` 为资源 `UID` 前 6 位，时间戳取对齐后的 `bucketStart`）。
   - 若总长度超过 63 字符，截断前缀并插入 `sha256(meter/kind/name/uid/stamp)[:8]`，后缀始终保留 `-<YYYYMMDDHHMM>`。
   - **收益**：同一租户在一小时内删除并重建同名 `worker-0` Pod 时，因 `UID` 不同会生成两条独立 `ResourceUsage`，彻底杜绝旧封账记录吞掉新同名 Pod 用量的 Bug。

### 3.5 水位线增量积分（Watermark Integration）

针对单个窗口 `[bucketStart, bucketEnd)` 内资源的实际活跃交集 `[overlapStart, overlapEnd)`（其中未结束资源的 `overlapEnd = min(now, bucketEnd)`）：

1. **新建窗口记录时**：
   - `deltaSecs = int64(overlapEnd.Sub(overlapStart).Seconds())`
   - 若窗口尚未关闭（`now < bucketEnd && !terminated`），令 `lastSampleTime = overlapStart.Add(time.Duration(deltaSecs) * time.Second)`（保留亚秒余数至下一周期，零截断漂移）；若窗口已关闭（`now >= bucketEnd || terminated`），按四舍五入或精确秒计算并令 `lastSampleTime = overlapEnd`，`windowClosed = true`。
   - 累加 `deltaSecs × currentRequests` 至 `status.usage`，保存 `status.requests = currentRequests`。
2. **更新未关闭窗口记录时**：
   - 若 `usage.Status.WindowClosed == true`，**直接跳过（幂等只读）**。
   - 取上一水位线 `prevSample = usage.Status.ActiveRange.LastSampleTime` 与上一阶段配额 `prevReqs = usage.Status.Requests`。
   - 计算增量秒数 `deltaSecs = int64(overlapEnd.Sub(prevSample).Seconds())`（当 `deltaSecs > 0` 时）：
     - 将 `deltaSecs × prevReqs` **增量叠加**到已有 `usage.Status.Usage` 上（同步累加 Prometheus Counter）；
     - 推进 `LastSampleTime`（未封口时 `prevSample + deltaSecs*1s`，封口时设为 `overlapEnd`）；
   - 将 `usage.Status.Requests` 更新为最新 `currentRequests`（若此刻发生了 KEP-753 扩缩容或 PVC 扩容，下一时间段即按新配额积分，前半段历史毫发无损）。

### 3.6 通用 Workload 溯源器（`pkg/metering/workload.go`）

```text
ResolveWorkload(ctx, client, namespace, obj) -> (workloadRef, ownerChain):
  1. 若 obj.OwnerReferences 为空:
     - 若存在标签 "app.kubernetes.io/instance" 或 "app.kubernetes.io/name"，构造虚拟逻辑归属或直接返回自身 ObjectReference
     - 默认返回自身 ObjectReference (Kind=Pod/PersistentVolumeClaim, Name=obj.Name, UID=obj.UID)
  2. 选择 controllerOwner = getControllerOf(obj)（无 controller:true 则取 OwnerReferences[0]）
  3. 循环向上溯源（最多 5 层，防止异常环路）：
     - 先查内存并发缓存 ownerCache[namespace + "/" + string(curOwner.UID)]
     - 若未命中缓存：
       - 对常见单层终态控制器（StatefulSet, DaemonSet）可直接判定为根（或统一用 PartialObjectMetadata 查询）
       - 构造 PartialObjectMetadata 设置 GVK = FromAPIVersionAndKind(curOwner.APIVersion, curOwner.Kind)
       - 通过 `mgr.GetAPIReader()`（非缓存直接读取器，避免对无集群级 Watch 权限的第三方自定义 CRD 启动阻塞式 Informer Reflector）调用 `reader.Get(ctx, {Namespace: namespace, Name: curOwner.Name}, metaObj)`
       - 若返回 NotFound 或 Forbidden（例如第三方未知自定义 CRD 未授予额外 RBAC）：优雅终止上溯，当前 curOwner 即作为顶层 WorkloadRef！（因为 Pod 的 OwnerReference 本身已包含 PyTorchJob / RayCluster / DevBox 等自定义 CRD 的完整 APIVersion/Kind/Name/UID）
       - 若 metaObj 存在上层 OwnerReferences，写入缓存并继续上溯；否则当前 curOwner 即为根负载，写入缓存并返回。
```

---

## 4. 控制器与事件驱动架构（`internal/controller`）

### 4.1 `ResourceMeterReconciler`（主计量与事件分发）

1. **监听拓扑（`SetupWithManager`）**：
   - `For(&meteringv1alpha1.ResourceMeter{})`
   - `Watches(&corev1.Pod{}, podEventHandler)`
   - `Watches(&corev1.PersistentVolumeClaim{}, pvcEventHandler)`
   - `Watches(&corev1.Namespace{}, nsEventHandler)`（当 Namespace 标签变化影响 `namespaceSelector` 时触发）
2. **轻量级事件过滤与删除快照缓存**：
   - **Predicate 过滤**：仅当 Pod/PVC 的 `Phase`、`NodeName`、`DeletionTimestamp`、`Spec.Resources`、`Status.ContainerStatuses[].AllocatedResources`、`Status.Capacity` 发生变化或触发 `Delete` 事件时才入队，忽略无关高频状态心跳，极大降低调谐负载。
   - **Delete 快照缓冲（`deletedSnapshot sync.Map`）**：当 Informer 收到 Pod/PVC 的 `DeleteEvent` 时，将携带的最终 `*corev1.Pod` / `*corev1.PersistentVolumeClaim` 暂存至 `deletedSnapshot`（Key 为 `ns/kind/name/uid`），触发目标单资源收尾调谐；收尾将对应活跃窗口置为 `WindowClosed: true` 后立即从 `deletedSnapshot` 移除。
3. **双粒度调谐路径**：
   - **单资源事件快速路径**（可独立封装单资源处理函数或按 Namespace 触发）：Pod/PVC 状态变更或删除时，仅匹配适用的 `ResourceMeter` 策略并调谐该单个 Pod/PVC 的当前窗口，O(1) 开销；
   - **周期性巡检路径**（`RequeueAfter: meter.Spec.CollectionInterval`）：推进所有运行中 Pod 与已绑定 PVC 的水位线，确保跨整点时旧窗口及时封账（`windowClosed: true`）并开启新整点窗口。
4. **Node 标签按需缓存读取**：
   - 仅当 `meter.Spec.Dimensions.NodeLabels` 非空且 `pod.Spec.NodeName != ""` 时，通过 `client.Get`（走 controller-runtime 本地 Informer/PartialObjectMetadata 缓存）读取对应 `Node` 的 Labels 提取实例规格或 GPU 卡型标签。

### 4.2 `ResourceUsageReconciler`（极简 O(1) 到期 TTL 回收）

修改文件：`internal/controller/resourceusage_controller.go`

1. **Predicate 过滤**：仅关注 `usage.Status.WindowClosed == true && usage.Spec.RetentionPeriod != nil && usage.Spec.RetentionPeriod.Duration > 0` 的对象（未封账活跃窗口完全不进入此 Reconciler）。
2. **Reconcile 逻辑**：
   ```go
   expireAt := usage.Spec.WindowEnd.Time.Add(usage.Spec.RetentionPeriod.Duration)
   now := r.now()
   if !now.Before(expireAt) {
       return ctrl.Result{}, client.IgnoreNotFound(r.Delete(ctx, usage))
   }
   return ctrl.Result{RequeueAfter: expireAt.Sub(now)}, nil
   ```
   无轮询扫描、无跨对象查询，精确按到期时间一次性删除过期账单。

---

## 5. RBAC、Helm Chart 与工程清单变更

### 5.1 RBAC 权限更新（由 `make manifests` 自动生成至 `config/rbac/role.yaml`）

在 `internal/controller/resourcemeter_controller.go` 更新 Kubebuilder RBAC 标记：
```go
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourcemeters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourcemeters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=namespaces;nodes;pods;persistentvolumeclaims,verbs=get;list;watch
// +kubebuilder:rbac:groups=apps,resources=replicasets;deployments;statefulsets;daemonsets,verbs=get;list;watch
// +kubebuilder:rbac:groups=batch,resources=jobs;cronjobs,verbs=get;list;watch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
```
> **说明**：对于单层控制链的开源/自定义 CRD（如 `PyTorchJob → Pod`），直接从 `pod.OwnerReferences` 即可完整获得顶层 `APIVersion/Kind/Name/UID`，**无需额外授予第三方 CRD 的 RBAC 权限**；若集群存在多层嵌套自定义 CRD（如 `RayCluster → SubGroup → Pod`），可在 Helm `values.yaml` 提供可选 `rbac.extraRules` 按需追加只读 `get;list;watch`。

### 5.2 交付物同步清单
1. 更新 `PROJECT` 中 `ResourceMeter` 的 `namespaced: false`。
2. 运行 `make manifests generate` 重新生成：
   - `config/crd/bases/metering.scclabs.dev_resourcemeters.yaml`
   - `config/crd/bases/metering.scclabs.dev_resourceusages.yaml`
   - `config/rbac/role.yaml`
   - `api/v1alpha1/zz_generated.deepcopy.go`
3. 同步更新 Helm Chart（`charts/metering/`）：
   - 将最新生成的两个 CRD 同步至 `charts/metering/templates/crd/`；
   - 更新 `charts/metering/templates/rbac/manager-role.yaml` 及 `resourcemeter-*-role.yaml`（`ResourceMeter` 辅助角色改为 `ClusterRole`）；
   - 在 `charts/metering/values.yaml` 增加可选 `rbac.extraRules: []` 与可选默认全局策略 `defaultMeter.enabled` 配置。
4. 更新示例清单 `config/samples/` 与文档（`README.md`、`AGENTS.md`、`docs/architecture.md`、`docs/crd.md`、`docs/deployment.md`），并执行 `make build-installer` 更新 `dist/install.yaml`。

---

## 6. 下游消费指南（用户与平台如何对接）

重构后，算子本身不包含任何单价或货币逻辑，通过标准 K8s API 与 Metrics 服务两类消费者：

1. **租户用户自助查看（Namespace 隔离）**：
   ```bash
   # 查看本租户 Namespace 下的计量账单（含所属 Workload、活跃秒数、封账状态）
   kubectl get rusage -n team-alpha

   # 按特定训练任务或 Deployment 筛选窗口用量
   kubectl get rusage -n team-alpha -l metering.scclabs.dev/workload-name=llama3-sft
   ```
2. **平台计费系统增量拉取对账（Cluster 只读权限）**：
   ```bash
   # 整点过后拉取全集群上一小时（如 2026-12-06 10:00 UTC）所有已封账不可变的计量切片
   kubectl get rusage -A \
     -l metering.scclabs.dev/window-closed=true,metering.scclabs.dev/window-start=202612061000 \
     -o json
   ```
   计费系统按 `item.metadata.namespace`（租户主键）、`item.spec.workloadRef`（应用维度）、`item.status.dimensions`（实例规格 / GPU 型号 / StorageClass 等计费因子）乘以平台侧单价表即可算出账单金额。

---

## 7. 分步执行与验收计划（Checklist）

执行改造时严格按以下 5 个原子步骤推进，每步均可独立编译验证：

- [x] **Step 1：重构 `api/v1alpha1` 类型与代码生成**
  - 改造 `api/v1alpha1/resourcemeter_types.go`（Cluster 作用域、移除 `resources[].unit`、新增 `DimensionExtractorSpec` 与 `ExcludeNamespaces`）。
  - 改造 `api/v1alpha1/resourceusage_types.go`（移除 `Cost`/`Workspace`/`InstanceType`/`ProvisioningTier`/旧 `ResourceAllocations`，引入 `WorkloadRef`、`ActiveTimeRange`、`corev1.ResourceList` 快照与无损 `UsageQuantities`）。
  - 更新 `PROJECT`，运行 `make manifests generate` 通过。
- [x] **Step 2：重构 `pkg/metering` 核心纯函数库与单元测试**
  - 实现通用 `EffectivePodResources`（支持 `AllocatedResources`、原生 Sidecar、`ephemeral-storage` 与任意域名扩展资源）及 `EffectivePVCStorage`（仅 `ClaimBound` + 优先 `Status.Capacity`）。
  - 实现对齐 UTC 桶的 `SliceWindows`、含 `UID` 短摘要的 `WindowRecordName` 与水位线增量积分函数 `IntegrateWindow`。
  - 实现带缓存的 `WorkloadResolver`（`ownerReferences` + `PartialObjectMetadata`）与通用 `ExtractDimensions`（Namespace / Resource / Node / PVC 属性）及 Prometheus 指标定义。
  - 编写完整表驱动单元测试覆盖：排队 Pending 跳过、同名重建防碰撞、KEP-753 原地扩缩容分段积分、PVC 扩容、Deployment/CronJob/PyTorchJob 溯源，运行 `go test ./pkg/metering/...` 全绿。
- [x] **Step 3：重构 `internal/controller` 双控制器与 `envtest` 集成测试**
  - 重构 `ResourceMeterReconciler`：支持 Namespace 过滤、Pod/PVC 事件监听、Delete 快照收尾封账、就地写入租户 Namespace 及标准检索标签维护。
  - 实现 `ResourceUsageReconciler`：基于 `windowEnd + retentionPeriod` 的精准定时器自动 GC。
  - 重写 `internal/controller/resourcemeter_controller_test.go` 与 `resourceusage_controller_test.go`，验证多租户隔离落盘、Deployment 溯源、Pod 删除即时封账、封闭窗口不可变及到期 TTL 自动清理，运行 `make test` 全绿。
- [x] **Step 4：同步 Helm Chart、Kustomize 清单与 Sample**
  - 同步 CRD 与 RBAC 至 `charts/metering/`，更新 `config/samples/` 与 `dist/install.yaml`。
  - 运行 `make helm-lint helm-template` 与 `make lint` 全绿。
- [x] **Step 5：更新项目文档**
  - 同步更新 `README.md`、`AGENTS.md`、`docs/architecture.md`、`docs/crd.md`、`docs/deployment.md`，确保文档与新 `v1alpha1` 实现一致。
