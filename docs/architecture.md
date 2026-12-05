# 架构与计费设计

`Metering`（`scclabs/metering`）是一个面向云原生与 AI 算力集群的 Kubernetes 资源计量算子，基于**请求申请量（requests）**（而非实际瞬时监控利用率）进行确定性计费计量。

## 整体架构

```text
ResourceMeter (计量配置)
    ↓ 定义选择器和计量维度
    ↓
ResourceMeter Controller
    ↓ 监控并筛选资源
    ├─ Pods (开发机、训练任务等)
    └─ PersistentVolumeClaims (存储)
    ↓ 读取 requests 并按窗口计算时长
ResourceUsage (计量结果)
    ↓ 包含资源分配量、累计资源·秒与归属维度
业务端计费系统
```

## 控制器调谐流程

1. 列举匹配 `spec.selector`（命名空间与标签选择器）的 `Pod` 与 `PersistentVolumeClaim`；
2. 抽取 `requests`、运行起止时间，并按 `spec.windowDuration`（如 `1h` UTC 整点对齐窗口）生成或更新幂等 `ResourceUsage`；
3. 为已关闭历史窗口锁止写入（`status.windowClosed=true`），并通过 `OwnerReference` 在删除 `ResourceMeter` 时级联清理；
4. 按 `spec.collectionInterval` 重新入队调谐。

`ResourceUsage` 控制器负责用量记录生命周期与保留期（`spec.retentionPeriod`）清理。

## 基于请求配额（Requests）计费原则

**计量来源**：

- **Pod**：`spec.containers[].resources.requests`，基于 KEP-753 Pod 调度语义（常规容器 + Sidecar Init 容器 + Init 峰值）计量 CPU、Memory、GPU（`nvidia.com/gpu`、`amd.com/gpu`、`gpu`）与 RDMA。
- **PVC**：`spec.resources.requests.storage`。

**不直接计量**：

- 瞬时 CPU/内存利用率（由 Prometheus 监控系统负责）
- `metrics-server` 实时监控采样数据

这样可确保计费模型简洁、确定且可重算对齐，并且零外部监控栈强依赖。

## 多级父资源与 Workspace 归属维度

`Metering` 自动从资源（及其所属 Namespace）标签中提取多级父资源与业务归属维度：

- **父资源提取模式**（写入 `spec.parentRefs[]`）：
  - `app.kubernetes.io/name` + `app.kubernetes.io/component`
  - `app` + `component`
  - `owner` + `owner-kind`
- **Workspace 与算力维度**（写入 `status`）：
  - `workspace.scclabs.dev/name`（兼容 `project`）→ `status.workspace`
  - `workspace.scclabs.dev/instance-type` → `status.instanceType`
  - `workspace.scclabs.dev/provisioning`（`OnDemand` / `Tidal` / `Spot`）→ `status.provisioningTier`
  - GPU 型号标签 → `status.allocations.gpuModel`
  - `spec.externalLabelKeys[]` → `status.dimensions`

示例 Pod 标签：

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

生成的 `ResourceUsage` 将包含：

```yaml
spec:
  parentRefs:
    - name: training-platform
      kind: worker
      labels:
        project: nlp-research
        team: ai-lab
```

业务端可据此按项目/Workspace、团队、实例规格、供给模式或父资源名称灵活聚合成本。

## 与 Prometheus 监控体系的关系

`Metering` 专注**确定性计费账本**，Prometheus 专注**运行时可观测性与利用率监控**，两者互补：

1. `Metering` 基于 `requests` 提供准确、公平的计费数据；
2. Prometheus 展示真实硬件与计算利用率；
3. 平台与用户结合两侧数据发现资源浪费并优化申请量。

## 相关文档

- [CRD 与 API 参考](crd.md)
- [安装与配置](deployment.md)
- [开发与发布](development.md)
