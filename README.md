# Metering

Metering 是一个通用的 Kubernetes 资源计量系统，用于计量用户申请的计算资源（CPU、内存、GPU）和存储资源（PVC），支持多级父资源信息，便于业务端按照父资源维度进行计费。

## 特性

- **基于申请量计费**：基于 KEP-753 Pod 调度语义（常规容器 + Sidecar Init 容器 + Init 峰值）计量 `requests`（CPU、内存、GPU、RDMA）和 PVC `storage`
- **确定性 UTC 整点窗口切片**：可选配置 `spec.windowDuration`（如 `1h`），按 UTC 整点对齐切片为幂等 `ResourceUsage`，已关闭窗口不再重写，防重启重算或漏算
- **Workspace 与异构算力维度**：自动提取 `workspace.scclabs.dev/name`（兼容 `project`）、`workspace.scclabs.dev/instance-type`、`workspace.scclabs.dev/provisioning`（OnDemand/Tidal/Spot）、GPU 型号及 `externalLabelKeys` 自定义标签维度
- **多资源类型支持**：CPU（`cpuCoreSeconds`）、内存（`memoryByteSeconds`）、GPU（`nvidia.com/gpu` / `amd.com/gpu` / `gpu`、`gpuSeconds`）、RDMA 与存储（`storageByteSeconds`）
- **灵活的资源选择器**：支持通过多命名空间、标签选择器筛选资源
- **Helm Chart 开箱部署**：内置 `charts/metering` Helm Chart 与预构建 `dist/install.yaml`

## 架构

```
ResourceMeter (计量配置)
    ↓ 定义选择器和计量维度
    ↓
ResourceMeter Controller
    ↓ 监控并筛选资源
    ├─ Pods (开发机、训练任务等)
    └─ PersistentVolumeClaims (存储)
    ↓ 读取 requests 并计算时长
ResourceUsage (计量结果)
    ↓ 包含资源分配量和运行时长
业务端计费系统
```

## 快速开始

### 前置条件

- Kubernetes 集群 1.20+
- kubectl 配置正确

### 安装

```bash
# 克隆仓库
git clone https://github.com/scclabs/metering.git
cd metering

# 安装 CRDs
make install

# 部署 operator
make deploy IMG=ghcr.io/scclabs/metering:latest
```

### 创建计量配置

#### 计量 Pod 资源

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

#### 计量 PVC 资源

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

### 查看计量结果

```bash
# 查看所有计量配置
kubectl get resourcemeters

# 查看计量结果
kubectl get resourceusages

# 查看详细信息
kubectl describe resourceusage pod-meter-<pod-name>
```

## API 参考

### ResourceMeter

| 字段 | 类型 | 描述 |
|------|------|------|
| `spec.selector` | ResourceSelector | 资源选择器（`namespaces`、`labelSelector`、`resourceTypes`） |
| `spec.resources[]` | ResourceMetric | 要计量的资源类型列表（`cpu`、`memory`、`gpu`、`storage`） |
| `spec.collectionInterval` | Duration | 数据收集间隔（默认 `1m`） |
| `spec.retentionPeriod` | Duration | 数据保留时长（默认 `168h`） |
| `spec.windowDuration` | Duration | 可选 UTC 整点对齐窗口时长（如 `1h`）；未设置时按资源保留单条累计记录 |
| `spec.externalLabelKeys[]` | string | 从被计量资源或其 Namespace 传播到 `status.dimensions` 的额外标签键 |

### ResourceUsage

| 字段 | 类型 | 描述 |
|------|------|------|
| `spec.meterRef` | string | 关联的 ResourceMeter 名称 |
| `spec.resourceRef` | ResourceReference | 被计量的资源引用 |
| `spec.parentRefs[]` | ResourceReference | 父资源信息列表 |
| `spec.timeRange` | TimeRange | 时间范围（`startTime`、`endTime`） |
| `spec.windowStart` | Time | 启用窗口计量时的 UTC 窗口起始边界 |
| `spec.windowEnd` | Time | 启用窗口计量时的 UTC 窗口结束边界 |
| `status.allocations` | ResourceAllocations | 资源申请量（`cpu`、`memory`、`gpu`/`gpus`、`gpuModel`、`rdma`、`storage`） |
| `status.runningHours` | string | 运行时长（小时） |
| `status.cpuCoreSeconds` | int64 | 累计 CPU 请求核·秒 |
| `status.gpuSeconds` | int64 | 累计 GPU 请求卡·秒 |
| `status.memoryByteSeconds` | int64 | 累计内存请求字节·秒 |
| `status.storageByteSeconds` | int64 | 累计存储请求字节·秒 |
| `status.workspace` | string | 解析出的所属 Workspace（来自 `workspace.scclabs.dev/name` 或兼容 `project`） |
| `status.instanceType` | string | 实例规格标签（来自 `workspace.scclabs.dev/instance-type`） |
| `status.provisioningTier` | string | 算力供给模式（`OnDemand` / `Tidal` / `Spot`） |
| `status.dimensions` | map[string]string | 通过 `externalLabelKeys` 提取的自定义维度标签 |
| `status.windowClosed` | bool | 标记历史 UTC 窗口已关闭，后续调谐跳过重写 |
| `status.cost` | string | 计费金额（可选） |

### 资源类型

- `cpu`: CPU 核心数
- `memory`: 内存字节数
- `gpu`: GPU 数量（支持 `nvidia.com/gpu`、`amd.com/gpu`、`gpu`；RDMA 设备计数记录在 `status.allocations.rdma`）
- `storage`: 存储字节数

## 多级父资源信息

Metering 自动从资源标签中提取父资源信息，支持常见的标签模式：

- `app.kubernetes.io/name` + `app.kubernetes.io/component`
- `app` + `component`
- `owner` + `owner-kind`

示例：

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: training-job-worker-1
  labels:
    app.kubernetes.io/name: training-platform
    app.kubernetes.io/component: worker
    project: nlp-research
    team: ai-lab
```

生成的 ResourceUsage 将包含：

```yaml
spec:
  parentRefs:
    - name: training-platform
      kind: worker
      labels:
        project: nlp-research
        team: ai-lab
```

业务端可以根据 `parentRefs` 和 `labels` 进行多维度计费聚合。

## 与 Prometheus 的关系

Metering 专注于**计费**，基于资源申请量（requests）计算费用。

Prometheus 专注于**监控**，提供实际使用率分析。

两者互补：
- Metering 提供准确、公平的计费数据
- Prometheus 帮助用户发现资源浪费，优化申请量

## 开发

### 本地运行

```bash
# 安装 CRDs
make install

# 运行 controller（使用当前 kubeconfig）
make run
```

### 测试

```bash
# 运行单元测试
make test

# 运行 lint
make lint-fix
```

### 构建镜像

```bash
export IMG=<your-registry>/metering:<tag>
make docker-build docker-push IMG=$IMG
```

## 部署选项

### 使用 Kustomize

```bash
make build-installer IMG=<your-registry>/metering:<tag>
kubectl apply -f dist/install.yaml
```

### 使用 Helm

```bash
# 从 OCI 仓库安装
helm install metering oci://ghcr.io/scclabs/charts/metering --version 0.2.0 \
  --namespace metering-system --create-namespace

# 或从本地 Chart 安装
helm install metering ./charts/metering --namespace metering-system --create-namespace
```

## 贡献

欢迎贡献！请提交 Issue 或 Pull Request。

## 许可证

Apache License 2.0

## 联系方式

- 作者：Taizeng Wu
- 仓库：https://github.com/scclabs/metering
