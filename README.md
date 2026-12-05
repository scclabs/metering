# Metering

`Metering`（`scclabs/metering`）是一个面向云原生与 AI 算力集群的 Kubernetes 资源计量算子，基于**请求申请量（requests）**（而非瞬时监控利用率）进行确定性计费计量，支持计算资源（CPU、内存、GPU、RDMA）与存储资源（PVC），并支持 UTC 整点窗口切片与多级父资源维度聚合。

## 核心能力

- **基于申请量计费**：基于 KEP-753 Pod 调度语义（常规容器 + Sidecar Init 容器 + Init 峰值）计量 `requests`（CPU、内存、GPU、RDMA）与 PVC `storage`。
- **确定性 UTC 整点窗口切片**：可选 `spec.windowDuration`（如 `1h`），按 UTC 整点对齐切片为幂等 `ResourceUsage`，已关闭窗口不再重写，防止重启重算或漏算。
- **Workspace 与多级父资源维度**：自动提取 `workspace.scclabs.dev/name`（兼容 `project`）、`instance-type`、`provisioning`、GPU 型号、`parentRefs[]` 与 `externalLabelKeys` 自定义维度。

## CRD 概览

| 资源 | Group / Version | 作用域 | 说明 |
|---|---|---|---|
| `ResourceMeter` | `metering.scclabs.dev/v1alpha1` | Namespaced | 声明资源选择器（命名空间/标签）、计量指标、采集周期与 UTC 窗口时长 |
| `ResourceUsage` | `metering.scclabs.dev/v1alpha1` | Namespaced | 记录单个资源（或单个 UTC 窗口）的申请量、累计资源·秒与归属维度 |

## 快速开始

```bash
helm install metering oci://ghcr.io/scclabs/charts/metering --version 0.2.1 \
  --namespace metering-system --create-namespace
```

验证安装：

```bash
kubectl get pods -n metering-system
kubectl get resourcemeters,resourceusages -A
```

## 文档索引

| 文档 | 内容 |
|---|---|
| [docs/architecture.md](docs/architecture.md) | 架构流程、基于 requests 的计费原则、父资源/Workspace 维度与 Prometheus 互补关系 |
| [docs/crd.md](docs/crd.md) | `ResourceMeter` 与 `ResourceUsage` 示例、spec/status 字段参考与资源类型 |
| [docs/deployment.md](docs/deployment.md) | Helm / Kustomize 安装、Chart 参数与控制器命令行参数 |
| [docs/development.md](docs/development.md) | 项目结构、开发测试命令、生成物约束与发布流程 |

## 许可证

Apache License 2.0。
