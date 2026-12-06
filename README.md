# Metering

`Metering`（`scclabs/metering`）是一个面向多租户云原生与 AI 算力集群的 Kubernetes 资源计量算子。算子以 **Kubernetes Namespace 为租户基础**，面向**通用 Workload**（原生控制器、开源框架与自定义 CRD），基于**请求配额（requests）**对计算与存储资源进行无损确定性计量，只产出客观计量数据而不参与定价计费。

## 核心能力

- **以 Namespace 为租户边界**：`ResourceMeter` 全局声明计量策略，`ResourceUsage` 就地落盘在各租户自身 `Namespace` 中，天然支持租户基于原生 K8s RBAC 自助查账与平台跨命名空间拉取结算。
- **面向通用 Workload 溯源**：基于 `metadata.ownerReferences` 与 `PartialObjectMetadata` 缓存链自动识别顶层根负载（`Deployment`、`StatefulSet`、`CronJob`、`PyTorchJob`、`RayCluster`、`InferenceService` 及任意自定义 CRD）。
- **无损计算与存储计量**：支持 KEP-753 调度语义与原地扩缩容（`AllocatedResources`），计量 CPU（毫核·秒）、内存（字节·秒）、临时存储（字节·秒）、PVC 持久存储（已绑定容量字节·秒）以及任意扩展设备（`nvidia.com/gpu`、`amd.com/gpu`、`rdma/hca` 等单位·秒）。
- **事件驱动 + 对齐 UTC 窗口账本**：监听 Pod / PVC 生命周期与删除事件，按对齐的 UTC 时间桶（默认 `1h`）水位线增量积分，历史已关闭窗口不可变并按 `retentionPeriod` 自动 TTL 回收。

## CRD 概览

| 资源 | Group / Version | 作用域 | 简称 | 说明 |
|---|---|---|---|---|
| `ResourceMeter` | `metering.scclabs.dev/v1alpha1` | `Cluster` | `rmeter` | 声明目标租户 Namespace 选择器、UTC 窗口时长、保留期与通用元数据标签提取规则 |
| `ResourceUsage` | `metering.scclabs.dev/v1alpha1` | `Namespaced` | `rusage` | 就地记录租户单个 Pod/PVC 在单个对齐 UTC 窗口内的有效请求快照、无损累计资源·秒与顶层 Workload 归属 |

## 快速开始

```bash
helm install metering oci://ghcr.io/scclabs/charts/metering --version 0.2.1 \
  --namespace metering-system --create-namespace
```

验证安装与查看计量数据：

```bash
kubectl get pods -n metering-system
kubectl get rmeter
kubectl get rusage -A
```

## 文档索引

| 文档 | 内容 |
|---|---|
| [docs/architecture.md](docs/architecture.md) | 多租户 Namespace 模型、通用 Workload 溯源、水位线增量积分架构与 Prometheus 互补关系 |
| [docs/crd.md](docs/crd.md) | `ResourceMeter` 与 `ResourceUsage` 示例、字段参考与标准查询标签 |
| [docs/deployment.md](docs/deployment.md) | Helm / Kustomize 安装、Chart 参数与控制器命令行参数 |
| [docs/development.md](docs/development.md) | 项目结构、开发测试命令、生成物约束与发布流程 |
| [docs/v1alpha1-refactor-plan.md](docs/v1alpha1-refactor-plan.md) | `v1alpha1` 重构技术规范与落地方案说明 |

## 许可证

Apache License 2.0。
