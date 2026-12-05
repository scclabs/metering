# CRD 与 API 参考

API Group 为 `metering.scclabs.dev/v1alpha1`，包含 `ResourceMeter`（计量配置）与 `ResourceUsage`（计量结果）两个 Namespaced CRD。

## ResourceMeter

### 示例配置

计量 Pod 计算资源：

```yaml
apiVersion: metering.scclabs.dev/v1alpha1
kind: ResourceMeter
metadata:
  name: pod-meter
  namespace: default
spec:
  selector:
    namespaces:
      - default
    labelSelector:
      matchLabels:
        app: myapp
  resources:
    - type: cpu
      unit: core-hour
    - type: memory
      unit: GiB-hour
    - type: gpu
      unit: gpu-hour
  collectionInterval: 1m
  retentionPeriod: 168h  # 7 days
```

计量 PVC 存储资源：

```yaml
apiVersion: metering.scclabs.dev/v1alpha1
kind: ResourceMeter
metadata:
  name: pvc-meter
  namespace: default
spec:
  selector:
    namespaces:
      - default
  resources:
    - type: storage
      unit: GiB
  collectionInterval: 5m
```

### spec 字段

| 字段 | 类型 | 描述 |
|---|---|---|
| `spec.selector` | `ResourceSelector` | 资源选择器（`namespaces`、`labelSelector`、`resourceTypes`） |
| `spec.resources[]` | `ResourceMetric` | 要计量的资源类型列表（`cpu`、`memory`、`gpu`、`storage`） |
| `spec.collectionInterval` | `Duration` | 数据收集间隔（默认 `1m`） |
| `spec.retentionPeriod` | `Duration` | 数据保留时长（默认 `168h`） |
| `spec.windowDuration` | `Duration` | 可选 UTC 整点对齐窗口时长（如 `1h`）；未设置时按资源保留单条累计记录 |
| `spec.externalLabelKeys[]` | `[]string` | 从被计量资源或其 Namespace 传播到 `status.dimensions` 的额外标签键 |

### 资源类型（`spec.resources[].type`）

- `cpu`：CPU 核心数（累计字段 `status.cpuCoreSeconds`）
- `memory`：内存字节数（累计字段 `status.memoryByteSeconds`）
- `gpu`：GPU 数量（支持 `nvidia.com/gpu`、`amd.com/gpu`、`gpu`，累计字段 `status.gpuSeconds`；RDMA 设备计数记录在 `status.allocations.rdma`）
- `storage`：存储字节数（累计字段 `status.storageByteSeconds`）

## ResourceUsage

| 字段 | 类型 | 描述 |
|---|---|---|
| `spec.meterRef` | `string` | 关联的 `ResourceMeter` 名称 |
| `spec.resourceRef` | `ResourceReference` | 被计量的资源引用 |
| `spec.parentRefs[]` | `[]ResourceReference` | 父资源信息列表 |
| `spec.timeRange` | `TimeRange` | 时间范围（`startTime`、`endTime`） |
| `spec.windowStart` | `Time` | 启用窗口计量时的 UTC 窗口起始边界 |
| `spec.windowEnd` | `Time` | 启用窗口计量时的 UTC 窗口结束边界 |
| `status.allocations` | `ResourceAllocations` | 资源申请量（`cpu`、`memory`、`gpu`/`gpus`、`gpuModel`、`rdma`、`storage`） |
| `status.runningHours` | `string` | 运行时长（小时） |
| `status.cpuCoreSeconds` | `int64` | 累计 CPU 请求核·秒 |
| `status.gpuSeconds` | `int64` | 累计 GPU 请求卡·秒 |
| `status.memoryByteSeconds` | `int64` | 累计内存请求字节·秒 |
| `status.storageByteSeconds` | `int64` | 累计存储请求字节·秒 |
| `status.workspace` | `string` | 解析出的所属 Workspace（来自 `workspace.scclabs.dev/name` 或兼容 `project`） |
| `status.instanceType` | `string` | 实例规格标签（来自 `workspace.scclabs.dev/instance-type`） |
| `status.provisioningTier` | `string` | 算力供给模式（`OnDemand` / `Tidal` / `Spot`） |
| `status.dimensions` | `map[string]string` | 通过 `externalLabelKeys` 提取的自定义维度标签 |
| `status.windowClosed` | `bool` | 标记历史 UTC 窗口已关闭，后续调谐跳过重写 |
| `status.cost` | `string` | 计费金额（可选） |
| `status.lastUpdateTime` | `Time` | 最近一次计算时间 |

## 常用查看命令

```bash
# 查看所有计量配置
kubectl get resourcemeters

# 查看计量结果
kubectl get resourceusages

# 查看详细信息
kubectl describe resourceusage pod-meter-<pod-name>
```
