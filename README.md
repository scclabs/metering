# Metering

`Metering`（`scclabs/metering`）是一个面向多租户云原生与 AI 算力集群的 Kubernetes 资源计量算子。算子以 **Kubernetes Namespace 为租户基础**，面向**通用 Workload**（原生控制器、开源框架与自定义 CRD），基于**请求配额（requests）**对计算、存储与平台资源进行无损确定性计量，只产出客观计量数据而不参与定价计费。

## 核心能力

- **以 Namespace 为租户边界与防篡改账本**：`ResourceMeter` 全局声明计量策略（支持 `spec.paused` 暂停与多策略重叠检测 `OverlapDetected`），`ResourceUsage` 与 `ResourceUsageSummary` 就地落盘在各租户自身 `Namespace` 中；支持在 Namespace 进入 `Terminating` 时自动封账、立即推送导出，并可选将最终副本归档至 `spec.archiveNamespace`（标注 `spec.sourceNamespace`）。通过 CRD CEL 校验规则与可选 `ValidatingAdmissionPolicy`（K8s 1.30+）防止账本被篡改或误删。
- **面向通用 Workload 溯源与多维元数据提取**：基于 `metadata.ownerReferences` 与 `PartialObjectMetadata` 缓存链自动识别顶层根负载（`Deployment`、`StatefulSet`、`CronJob`、`PyTorchJob`、`RayCluster`、`InferenceService` 及任意自定义 CRD），并支持 9 层声明式维度提取（Namespace / Workload / Node / Resource 标签与注解、内置字段与键别名重命名）。
- **无损多资源计量与灵活策略**：
  - **Pod 计算与设备资源**：支持 KEP-753 原地扩缩容（`AllocatedResources`）、KEP-2837 Pod 级资源（`spec.resources`）、`spec.overhead`、动态资源分配 DRA（`resource.k8s.io/v1` 与 `v1beta1` `ResourceClaim` 按 `dra.resource.k8s.io/<deviceClass>` 计量），以及可配置 `podPolicy`（`startPolicy`: `Scheduled`/`Running`；`resourcePolicy`: `Requests`/`RequestsOrLimits`/`MaxRequestsLimits`）。
  - **存储与扩展计量类型**：支持已绑定 PVC（修正 `WaitForFirstConsumer` 延迟绑定起始时间，排除 Pending 排队时长）、`VolumeSnapshot`（`snapshot.storage.k8s.io/v1` 自动探测开启）、`LoadBalancer` `Service`（`service.k8s.io/loadbalancer`）、租户池化 `Node` 与 `ResourceQuota`；无损计量 CPU（毫核·秒）、内存（字节·秒）、临时存储（字节·秒）、PVC 持久存储（字节·秒）、Snapshot 存储（字节·秒）及任意扩展设备（`nvidia.com/gpu`、`amd.com/gpu`、`rdma/hca`、`dra.resource.k8s.io/*` 等单位·秒）。
- **事件驱动 + 对齐 UTC 窗口与 Rollup 汇总**：监听生命周期与删除事件，按对齐的 UTC 时间桶（默认 `1h`）水位线增量积分，支持算子优雅关闭时刷盘未处理删除快照；支持 `spec.rollup` 按周期桶（默认 `24h`）聚合生成 `ResourceUsageSummary` 并可选在封账及导出完成后压缩清理源明细。
- **外部导出管道与导出确认保持**：支持 HTTP Webhook（Bearer / HMAC-SHA256）、S3 兼容对象存储（原生 AWS SigV4）与本地原子 JSONL File 三类 Sink，支持 `json`、`cloudevents`（v1.0）与纯用量无定价 FinOps `focus` 格式；通过 `status.exported` 与 `exportMaxHoldPeriod` 确保记录在成功导出前不被 TTL 过早回收。
- **CLI 工具与自监控可观测性**：提供 `kubectl-metering` 插件（`query`/`summary`、`export`），并暴露完整的 Prometheus 租户与算子自监控指标、告警规则（`PrometheusRule`）及 Grafana Dashboard。

## CRD 概览

| 资源 | Group / Version | 作用域 | 简称 | 说明 |
|---|---|---|---|---|
| `ResourceMeter` | `metering.scclabs.dev/v1alpha1` | `Cluster` | `rmeter` | 声明目标租户 Namespace 选择器、UTC 窗口时长、Pod/Node 计量策略、外部导出 Sink、Rollup 汇总与维度提取规则 |
| `ResourceUsage` | `metering.scclabs.dev/v1alpha1` | `Namespaced` | `rusage` | 就地记录单个资源在单个对齐 UTC 窗口内的有效请求快照、无损累计资源·秒、导出状态与顶层 Workload 归属 |
| `ResourceUsageSummary` | `metering.scclabs.dev/v1alpha1` | `Namespaced` | `rusummary` | 按 `rollup.windowDuration` 与 `groupBy` 聚合已封账 `ResourceUsage` 的周期汇总账本，支持长期留存与汇总导出 |

## 快速开始

使用 Helm 安装：

```bash
helm install metering oci://ghcr.io/scclabs/charts/metering \
  --namespace metering-system --create-namespace
```

验证安装与查看计量数据：

```bash
kubectl get pods -n metering-system
kubectl get rmeter
kubectl get rusage -A
kubectl get rusummary -A
```

构建并使用 `kubectl-metering` CLI 插件按小时/工作负载汇总或导出（详见 [docs/deployment.md](docs/deployment.md)）：

```bash
make build-cli
./bin/kubectl-metering query -A --from 24h
./bin/kubectl-metering export -A --closed-only --format focus > metering-focus.jsonl
```

## 文档索引

| 文档 | 内容 |
|---|---|
| [docs/architecture.md](docs/architecture.md) | 多租户与 Terminating 刷盘归档、防篡改机制、DRA/PodPolicy/新资源计量、外部导出、Rollup 与自监控架构 |
| [docs/crd.md](docs/crd.md) | `ResourceMeter`、`ResourceUsage` 与 `ResourceUsageSummary` 字段参考、CEL 校验保证、标准标签与 TTL 导出保持语义 |
| [docs/deployment.md](docs/deployment.md) | Helm / Kustomize 安装、Chart 参数、命令行参数、`kubectl-metering` CLI 与 Prometheus 自监控指标参考 |
| [docs/development.md](docs/development.md) | 项目结构、开发测试与 CLI 构建命令、生成物与 Helm Chart 同步约束及发布流程 |
| [docs/implementation-plan.md](docs/implementation-plan.md) | 极简解耦、万倍级性能/降耗/规模引擎演进、接口文档一致性治理与零缺陷零信任安全实施方案 |

## 许可证

Apache License 2.0。
